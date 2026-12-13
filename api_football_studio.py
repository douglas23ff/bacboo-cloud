# Football Studio — coletor público Cassino Stats + análise estatística.
# Usa somente o histórico público do Cassino Stats (atraso declarado de ~15 min).
# Não usa WebSocket autenticado, cookies, tokens ou dados privados da mesa.

import os
import re
import json
import time
import hashlib
import sqlite3
import threading
import datetime as dt
from collections import Counter
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from flask import Blueprint, jsonify, request, Response

football_studio_bp = Blueprint("football_studio", __name__)

SOURCE_URL = "https://cassinostats.com/jogo/football-studio/estatisticas"
SOURCE_NAME = "Cassino Stats — histórico público"
POLL_SECONDS = max(180, int(os.getenv("FOOTBALL_STUDIO_POLL_SECONDS", "300")))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("FOOTBALL_STUDIO_DATA_DIR", os.path.join(BASE_DIR, "dados"))
DB_PATH = os.getenv("FOOTBALL_STUDIO_DB", os.path.join(DATA_DIR, "football_studio.sqlite3"))

try:
    LOCAL_TZ = ZoneInfo("America/Sao_Paulo")
except Exception:
    LOCAL_TZ = dt.timezone(dt.timedelta(hours=-3))

OUTCOMES = ("CASA", "VISITANTE", "EMPATE")
LABELS = {"CASA": "Casa", "VISITANTE": "Visitante", "EMPATE": "Empate"}
RAW_PROB = {"CASA": 46.27, "VISITANTE": 46.27, "EMPATE": 7.47}
PROB_TOTAL = sum(RAW_PROB.values())
PROB = {key: value / PROB_TOTAL for key, value in RAW_PROB.items()}

_lock = threading.RLock()
_worker = None
_stop = threading.Event()
_state = {
    "ultima_consulta": None,
    "ultima_rodada": None,
    "novas_na_ultima_consulta": 0,
    "erro": None,
    "coletor_ativo": False,
}

os.makedirs(DATA_DIR, exist_ok=True)


def _db():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def _init_db():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with _db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS football_studio_rounds (
                round_id TEXT PRIMARY KEY,
                event_at TEXT NOT NULL,
                outcome TEXT NOT NULL,
                source_rank INTEGER NOT NULL DEFAULT 0,
                captured_at TEXT NOT NULL,
                source_url TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_fs_event_at
            ON football_studio_rounds(event_at)
        """)


def _outcome_from_label(label):
    value = (label or "").strip().lower()
    if "visitante" in value or "away" in value:
        return "VISITANTE"
    if "empate" in value or "tie" in value or "draw" in value:
        return "EMPATE"
    if re.search(r"\bcasa\b", value) or re.search(r"\bhome\b", value):
        return "CASA"
    return None


def parse_public_history(html, now=None):
    """Extrai apenas as linhas do bloco 'Histórico completo' da página pública."""
    soup = BeautifulSoup(html, "html.parser")
    lines = soup.get_text("\n", strip=True).splitlines()

    start = None
    for index, line in enumerate(lines):
        if "histórico completo" in line.strip().lower() or "historico completo" in line.strip().lower():
            start = index + 1
            break
    if start is None:
        raise ValueError("O bloco 'Histórico completo' não foi encontrado na página pública.")

    if now is None:
        now = dt.datetime.now(LOCAL_TZ)
    if now.tzinfo is None:
        now = now.replace(tzinfo=LOCAL_TZ)

    current_date = now.date()
    parsed = []
    occurrence_by_minute = {}
    source_rank = 0

    for raw_line in lines[start:]:
        line = re.sub(r"\s+", " ", raw_line).strip()
        if not line:
            continue
        lowered = line.lower()
        if lowered.startswith("como calculamos") or lowered.startswith("jogo responsável") or lowered.startswith("jogo responsavel"):
            break

        date_match = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", line)
        if date_match:
            day, month, year = map(int, date_match.groups())
            current_date = dt.date(year, month, day)
            continue

        result_match = re.match(
            r"^(?:\d+\.\s*)?(\d{1,2}):(\d{2})\s+(Casa(?:\s*\(Home\))?|Visitante(?:\s*\(Away\))?|Empate|Home|Away|Tie|Draw)\b",
            line,
            flags=re.IGNORECASE,
        )
        if not result_match:
            continue

        hour, minute = int(result_match.group(1)), int(result_match.group(2))
        outcome = _outcome_from_label(result_match.group(3))
        if outcome not in OUTCOMES:
            continue

        event_dt = dt.datetime.combine(
            current_date, dt.time(hour=hour, minute=minute), tzinfo=LOCAL_TZ
        )
        minute_key = (event_dt.isoformat(timespec="minutes"), outcome)
        occurrence = occurrence_by_minute.get(minute_key, 0)
        occurrence_by_minute[minute_key] = occurrence + 1

        stable_key = f"{minute_key[0]}|{outcome}|{occurrence}"
        round_id = hashlib.sha256(stable_key.encode("utf-8")).hexdigest()[:32]

        parsed.append({
            "round_id": round_id,
            "event_at": event_dt.isoformat(timespec="minutes"),
            "outcome": outcome,
            "source_rank": source_rank,
        })
        source_rank += 1

    if not parsed:
        raise ValueError("A página abriu, mas nenhuma rodada pública foi reconhecida.")
    return parsed


def _fetch_and_store():
    now = dt.datetime.now(LOCAL_TZ)
    response = requests.get(
        SOURCE_URL,
        headers={
            "User-Agent": "RJbet-FootballStudio-Stats/1.0 (+public historical data)",
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.7",
        },
        timeout=25,
    )
    response.raise_for_status()
    parsed = parse_public_history(response.text, now=now)
    captured_at = now.isoformat(timespec="seconds")
    inserted = 0

    with _db() as conn:
        for item in parsed:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO football_studio_rounds
                (round_id, event_at, outcome, source_rank, captured_at, source_url)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    item["round_id"], item["event_at"], item["outcome"],
                    item["source_rank"], captured_at, SOURCE_URL,
                ),
            )
            if cursor.rowcount:
                inserted += 1
            else:
                conn.execute(
                    "UPDATE football_studio_rounds SET source_rank=? WHERE round_id=?",
                    (item["source_rank"], item["round_id"]),
                )

    latest = parsed[0]
    with _lock:
        _state["ultima_consulta"] = captured_at
        _state["ultima_rodada"] = latest["event_at"]
        _state["novas_na_ultima_consulta"] = inserted
        _state["erro"] = None
        _state["coletor_ativo"] = True
    return inserted


def _collector_loop():
    while not _stop.is_set():
        try:
            _fetch_and_store()
        except Exception as exc:
            with _lock:
                _state["erro"] = f"{type(exc).__name__}: {exc}"
                _state["coletor_ativo"] = False
        _stop.wait(POLL_SECONDS)


def iniciar_coletor():
    global _worker
    with _lock:
        if _worker and _worker.is_alive():
            return True
        _stop.clear()
        _worker = threading.Thread(
            target=_collector_loop,
            name="football-studio-public-collector",
            daemon=True,
        )
        _worker.start()
    return True


def _read_rows(limit=None):
    with _db() as conn:
        if limit:
            rows = conn.execute(
                """
                SELECT round_id, event_at, outcome, captured_at, source_url
                FROM football_studio_rounds
                ORDER BY event_at DESC, source_rank ASC
                LIMIT ?
                """,
                (int(limit),),
            ).fetchall()
            return [dict(row) for row in reversed(rows)]
        rows = conn.execute(
            """
            SELECT round_id, event_at, outcome, captured_at, source_url
            FROM football_studio_rounds
            ORDER BY event_at ASC, source_rank DESC
            """
        ).fetchall()
        return [dict(row) for row in rows]


def _streak_info(sequence):
    if not sequence:
        return {"resultado": None, "quantidade": 0}
    latest = sequence[-1]
    count = 0
    for value in reversed(sequence):
        if value != latest:
            break
        count += 1
    return {"resultado": latest, "quantidade": count}


def _max_streaks(sequence):
    maxima = {key: 0 for key in OUTCOMES}
    current = None
    length = 0
    for value in sequence:
        if value == current:
            length += 1
        else:
            current, length = value, 1
        if value in maxima:
            maxima[value] = max(maxima[value], length)
    return maxima


def _droughts(sequence):
    result = {}
    for outcome in OUTCOMES:
        try:
            last_index = max(i for i, value in enumerate(sequence) if value == outcome)
            result[outcome] = len(sequence) - 1 - last_index
        except ValueError:
            result[outcome] = None
    return result


def _pattern_analysis(sequence):
    patterns = []
    tests_total = 27
    z_threshold = 3.2  # triagem conservadora; aproximação Bonferroni para 27 comparações

    for length in (2, 3, 4):
        for base in OUTCOMES:
            following = [
                sequence[index]
                for index in range(length, len(sequence))
                if all(value == base for value in sequence[index - length:index])
            ]
            n = len(following)
            counts = Counter(following)
            distribution = {}
            significant = []

            for outcome in OUTCOMES:
                count = counts.get(outcome, 0)
                p = PROB[outcome]
                expected = n * p
                variance = n * p * (1 - p)
                z = (count - expected) / (variance ** 0.5) if variance > 0 else 0.0
                distribution[outcome] = {
                    "vezes": count,
                    "percentual": round((count / n) * 100, 2) if n else 0,
                    "esperado_percentual": round(p * 100, 2),
                    "z": round(z, 2) if n else None,
                }
                if n >= 30 and expected >= 5 and (n - expected) >= 5 and abs(z) >= z_threshold:
                    significant.append(outcome)

            if n < 30:
                status = "AMOSTRA PEQUENA"
            elif significant:
                status = "DESVIO HISTÓRICO — NÃO É PREVISÃO"
            else:
                status = "SEM DESVIO FORTE"

            patterns.append({
                "condicao": f"{length}x {LABELS[base]} seguidas",
                "base": base,
                "tamanho_sequencia": length,
                "amostras": n,
                "distribuicao": distribution,
                "status": status,
                "criterio": f"|z| ≥ {z_threshold} em triagem conservadora de {tests_total} comparações",
            })
    return patterns


def _analyze(rows, window):
    sequence = [row["outcome"] for row in rows if row["outcome"] in OUTCOMES]
    n = len(sequence)
    counts = Counter(sequence)
    frequencies = []

    for outcome in OUTCOMES:
        count = counts.get(outcome, 0)
        frequencies.append({
            "resultado": outcome,
            "nome": LABELS[outcome],
            "vezes": count,
            "percentual": round(count / n * 100, 2) if n else 0,
            "teorico": RAW_PROB[outcome],
            "diferenca_pp": round((count / n * 100) - RAW_PROB[outcome], 2) if n else None,
        })

    transitions = []
    for previous in OUTCOMES:
        next_counts = Counter(
            sequence[index]
            for index in range(1, n)
            if sequence[index - 1] == previous
        )
        total = sum(next_counts.values())
        transitions.append({
            "anterior": previous,
            "anterior_nome": LABELS[previous],
            "total": total,
            "proximos": {
                outcome: {
                    "vezes": next_counts.get(outcome, 0),
                    "percentual": round(next_counts.get(outcome, 0) / total * 100, 2) if total else 0,
                }
                for outcome in OUTCOMES
            },
        })

    last_event = rows[-1]["event_at"] if rows else None
    delay_minutes = None
    if last_event:
        try:
            event_dt = dt.datetime.fromisoformat(last_event)
            delay_minutes = max(0, round((dt.datetime.now(LOCAL_TZ) - event_dt).total_seconds() / 60, 1))
        except Exception:
            pass

    return {
        "fonte": SOURCE_NAME,
        "url_fonte": SOURCE_URL,
        "janela": window,
        "rodadas_analisadas": n,
        "frequencias": frequencies,
        "sequencia_atual": _streak_info(sequence),
        "secas_atuais": _droughts(sequence),
        "maiores_sequencias": _max_streaks(sequence),
        "transicoes": transitions,
        "padroes": _pattern_analysis(sequence),
        "ultima_rodada_publica": last_event,
        "atraso_estimado_minutos": delay_minutes,
        "aviso": "Estatística descritiva de resultados passados. Cada rodada é independente; isto não prevê nem recomenda a próxima aposta.",
    }


@football_studio_bp.get("/football-studio/status")
def football_studio_status():
    with _lock:
        state = dict(_state)
    with _db() as conn:
        total = conn.execute("SELECT COUNT(*) FROM football_studio_rounds").fetchone()[0]
    delay = None
    if state.get("ultima_rodada"):
        try:
            event_dt = dt.datetime.fromisoformat(state["ultima_rodada"])
            delay = max(0, round((dt.datetime.now(LOCAL_TZ) - event_dt).total_seconds() / 60, 1))
        except Exception:
            pass
    return jsonify({
        "jogo": "Football Studio",
        "fonte": SOURCE_NAME,
        "url_fonte": SOURCE_URL,
        "atraso_declarado_fonte": "aproximadamente 15 minutos",
        "intervalo_de_consulta_segundos": POLL_SECONDS,
        "rodadas_armazenadas": total,
        "atraso_estimado_minutos": delay,
        **state,
    })


@football_studio_bp.get("/football-studio/ultima")
def football_studio_ultima():
    rows = _read_rows(1)
    return jsonify(rows[-1] if rows else {"status": "aguardando_primeira_coleta"})


@football_studio_bp.get("/football-studio/historico")
def football_studio_historico():
    try:
        limit = max(1, min(5000, int(request.args.get("limit", "100"))))
    except ValueError:
        limit = 100
    return jsonify(list(reversed(_read_rows(limit))))


@football_studio_bp.get("/football-studio/analise")
def football_studio_analise():
    value = request.args.get("janela", "1000").lower()
    if value in ("tudo", "all"):
        rows = _read_rows()
        label = "tudo"
    else:
        try:
            limit = max(30, min(20000, int(value)))
        except ValueError:
            limit = 1000
        rows = _read_rows(limit)
        label = str(limit)
    return jsonify(_analyze(rows, label))


DASHBOARD_HTML = r"""
<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>RJbet Intelligence · Football Studio</title>
<style>
:root{color-scheme:dark;--bg:#08090c;--panel:#12151b;--line:#272d37;--muted:#9aa3b2;--orange:#ff8617;--text:#f4f6fa}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px Inter,system-ui,Arial,sans-serif}
main{max-width:1180px;margin:0 auto;padding:26px 18px 50px}
header{display:flex;align-items:center;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:20px}
h1{font-size:23px;margin:0}h2{font-size:15px;margin:0 0 14px}
small,.muted{color:var(--muted)}a{color:var(--orange)}
.toolbar{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
select,button{background:#1a2029;border:1px solid var(--line);color:var(--text);padding:10px 12px;border-radius:9px}
button{cursor:pointer}button:hover{border-color:var(--orange)}
.status{padding:11px 14px;border:1px solid var(--line);border-radius:10px;background:var(--panel);margin-bottom:16px}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:14px 0}
.card,.panel{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:15px;min-width:0}
.metric{font-size:24px;font-weight:750;margin-top:7px}.orange{color:var(--orange)}
.columns{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:12px}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:9px 7px;border-bottom:1px solid var(--line)}th{color:var(--muted);font-weight:600}
.pills{display:flex;gap:6px;flex-wrap:wrap;margin-top:12px}.pill{padding:7px 10px;border-radius:7px;background:#202631;font-weight:700}
.pill.CASA{color:#ff7373}.pill.VISITANTE{color:#65a8ff}.pill.EMPATE{color:#e5c46a}
.bar{height:7px;background:#252c37;border-radius:20px;overflow:hidden;margin-top:5px}.bar span{display:block;height:100%;background:var(--orange)}
.pattern{padding:10px 0;border-bottom:1px solid var(--line)}.pattern:last-child{border:0}
footer{margin-top:18px;color:var(--muted);font-size:12px;line-height:1.5}
@media(max-width:800px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}.columns{grid-template-columns:1fr}}
@media(max-width:430px){main{padding:18px 12px}.metric{font-size:20px}h1{font-size:19px}}
</style>
</head>
<body><main>
<header>
  <div><div class="muted">RJbet Intelligence</div><h1>Football Studio · Análise estatística</h1></div>
  <div class="toolbar"><label for="window">Janela</label>
    <select id="window"><option value="100">100 rodadas</option><option value="500">500 rodadas</option><option value="1000" selected>1.000 rodadas</option><option value="5000">5.000 rodadas</option><option value="tudo">Todo o histórico salvo</option></select>
    <button onclick="loadData()">Atualizar</button>
  </div>
</header>
<div class="status" id="status">Conectando à fonte pública…</div>
<div class="grid" id="metrics"></div>
<div class="panel">
  <h2>Resultados mais recentes</h2><div class="pills" id="recent"></div>
</div>
<div class="columns">
  <section class="panel"><h2>Frequência observada x teórica</h2><div id="frequencies"></div></section>
  <section class="panel"><h2>Sequência e intervalo atual</h2><div id="streaks"></div></section>
</div>
<div class="columns">
  <section class="panel"><h2>Transições observadas</h2><div id="transitions"></div></section>
  <section class="panel"><h2>O que aconteceu após sequências</h2><div id="patterns"></div></section>
</div>
<footer>
  Fonte: <a href="https://cassinostats.com/jogo/football-studio/estatisticas" target="_blank" rel="noopener">Cassino Stats</a>.
  O histórico público tem atraso declarado de aproximadamente 15 minutos. Esta tela mede ocorrências passadas;
  não prevê a próxima rodada nem constitui recomendação de aposta. Resultados insuficientes ou fonte indisponível
  serão identificados, sem preencher lacunas com dados fictícios.
</footer>
</main>
<script>
const names={CASA:"Casa",VISITANTE:"Visitante",EMPATE:"Empate"};
const cls={CASA:"CASA",VISITANTE:"VISITANTE",EMPATE:"EMPATE"};
const pct=n=>Number(n||0).toLocaleString("pt-BR",{maximumFractionDigits:2})+"%";
async function getJSON(url){const r=await fetch(url,{cache:"no-store"});if(!r.ok)throw new Error("HTTP "+r.status);return r.json()}
async function loadData(){
 const w=document.getElementById("window").value;
 try{
  const [s,a,h]=await Promise.all([getJSON("/football-studio/status"),getJSON("/football-studio/analise?janela="+w),getJSON("/football-studio/historico?limit=20")]);
  const age=s.atraso_estimado_minutos==null?"sem horário":Math.round(s.atraso_estimado_minutos)+" min";
  document.getElementById("status").innerHTML="<b>"+(s.erro?"Fonte com erro":"Coletor iniciado")+"</b> · "+s.rodadas_armazenadas+" rodadas salvas · última rodada: "+(s.ultima_rodada||"aguardando")+
   " · atraso observado: "+age+" · consulta: "+(s.ultima_consulta||"pendente")+(s.erro?"<br><span class='orange'>"+s.erro+"</span>":"");
  document.getElementById("metrics").innerHTML=[
   ["Rodadas analisadas",a.rodadas_analisadas],["Casa",pct(a.frequencias[0]?.percentual)],["Visitante",pct(a.frequencias[1]?.percentual)],["Empate",pct(a.frequencias[2]?.percentual)]
  ].map((x,i)=>"<div class='card'><div class='muted'>"+x[0]+"</div><div class='metric "+(i?"orange":"")+"'>"+x[1]+"</div></div>").join("");
  document.getElementById("recent").innerHTML=h.map(x=>"<span class='pill "+cls[x.outcome]+"'>"+names[x.outcome]+"</span>").join("")||"Aguardando histórico";
  document.getElementById("frequencies").innerHTML="<table><thead><tr><th>Resultado</th><th>Vezes</th><th>Observado</th><th>Teórico</th></tr></thead><tbody>"+
   a.frequencias.map(x=>"<tr><td>"+x.nome+"</td><td>"+x.vezes+"</td><td>"+pct(x.percentual)+"<div class='bar'><span style='width:"+Math.min(100,x.percentual)+"%'></span></div></td><td>"+pct(x.teorico)+"</td></tr>").join("")+"</tbody></table>";
  const st=a.sequencia_atual;
  document.getElementById("streaks").innerHTML="<p>Sequência atual: <b>"+(st.resultado?names[st.resultado]:"—")+" × "+st.quantidade+"</b></p>"+
   "<table><tbody>"+Object.entries(a.secas_atuais).map(([k,v])=>"<tr><td>"+names[k]+"</td><td>"+(v==null?"não apareceu":v+" rodadas sem sair")+"</td><td>máx. sequência: "+a.maiores_sequencias[k]+"</td></tr>").join("")+"</tbody></table>";
  document.getElementById("transitions").innerHTML="<table><thead><tr><th>Depois de</th><th>Casa</th><th>Visitante</th><th>Empate</th><th>N</th></tr></thead><tbody>"+
   a.transicoes.map(x=>"<tr><td>"+x.anterior_nome+"</td>"+["CASA","VISITANTE","EMPATE"].map(k=>"<td>"+pct(x.proximos[k].percentual)+"</td>").join("")+"<td>"+x.total+"</td></tr>").join("")+"</tbody></table>";
  document.getElementById("patterns").innerHTML=a.padroes.map(p=>"<div class='pattern'><b>"+p.condicao+"</b> · N="+p.amostras+"<br><small>"+p.status+"</small><div class='muted'>"+
   ["CASA","VISITANTE","EMPATE"].map(k=>names[k]+": "+pct(p.distribuicao[k].percentual)+" ("+p.distribuicao[k].vezes+")").join(" · ")+"</div></div>").join("");
 }catch(e){document.getElementById("status").innerHTML="<span class='orange'>Não foi possível carregar os dados: "+e.message+"</span>"}
}
document.getElementById("window").addEventListener("change",loadData);
loadData();setInterval(loadData,60000);
</script></body></html>
"""


@football_studio_bp.get("/football-studio/dashboard")
def football_studio_dashboard():
    return Response(DASHBOARD_HTML, mimetype="text/html; charset=utf-8")


_init_db()
