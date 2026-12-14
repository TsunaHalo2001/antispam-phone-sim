"""
Simulador telefonico WebSocket integrado con la API AntiSpam (Render / local).
Asigna un numero real del dataset al conectar y lo libera al cerrar la sesion.
"""
import asyncio
import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("phone-sim")

ANTISPAM_API_URL = os.getenv("ANTISPAM_API_URL", "https://antispam-system.onrender.com").rstrip("/")
STATIC_DIR = Path(__file__).parent / "static"

# 25 lineas reales generadas por scripts/seed.py (random.seed(42))
PHONE_POOL: list[dict[str, str]] = [
    {"numero": "573152320821", "usuario_id": "USR-00001", "troncal_id": "TR-008", "nombre": "Banco Andino"},
    {"numero": "573165707197", "usuario_id": "USR-00002", "troncal_id": "TR-005", "nombre": "Clinica del Valle"},
    {"numero": "573235438436", "usuario_id": "USR-00003", "troncal_id": "TR-016", "nombre": "EPS Salud Total"},
    {"numero": "573237099076", "usuario_id": "USR-00004", "troncal_id": "TR-014", "nombre": "Seguros Pacifico"},
    {"numero": "573100987737", "usuario_id": "USR-00005", "troncal_id": "TR-002", "nombre": "Universidad Central"},
    {"numero": "573015944126", "usuario_id": "USR-00006", "troncal_id": "TR-012", "nombre": "Gas Natural Valle"},
    {"numero": "573151264748", "usuario_id": "USR-00007", "troncal_id": "TR-008", "nombre": "Energia del Occidente"},
    {"numero": "573044785687", "usuario_id": "USR-00008", "troncal_id": "TR-012", "nombre": "Aerolinea Condor"},
    {"numero": "573052641282", "usuario_id": "USR-00009", "troncal_id": "TR-009", "nombre": "Tienda Exito Norte"},
    {"numero": "573163426900", "usuario_id": "USR-00010", "troncal_id": "TR-007", "nombre": "Notaria 3"},
    {"numero": "573117351517", "usuario_id": "USR-00011", "troncal_id": "TR-003", "nombre": "Valentina Garcia"},
    {"numero": "573109281552", "usuario_id": "USR-00012", "troncal_id": "TR-002", "nombre": "Mateo Montoya"},
    {"numero": "573160852264", "usuario_id": "USR-00013", "troncal_id": "TR-005", "nombre": "Camila Ramirez"},
    {"numero": "573049255661", "usuario_id": "USR-00014", "troncal_id": "TR-012", "nombre": "Luis Gomez"},
    {"numero": "573005171716", "usuario_id": "USR-00015", "troncal_id": "TR-003", "nombre": "Laura Rodriguez"},
    {"numero": "573232592974", "usuario_id": "USR-00016", "troncal_id": "TR-014", "nombre": "Juan Lopez"},
    {"numero": "573154476257", "usuario_id": "USR-00017", "troncal_id": "TR-006", "nombre": "Ana Hernandez"},
    {"numero": "573163818418", "usuario_id": "USR-00018", "troncal_id": "TR-006", "nombre": "Luis Arias"},
    {"numero": "573248996207", "usuario_id": "USR-00019", "troncal_id": "TR-015", "nombre": "Camila Rivera"},
    {"numero": "573187321474", "usuario_id": "USR-00020", "troncal_id": "TR-005", "nombre": "Andres Rivera"},
    {"numero": "573243305700", "usuario_id": "USR-00021", "troncal_id": "TR-015", "nombre": "Luis Ortiz"},
    {"numero": "573166851696", "usuario_id": "USR-00022", "troncal_id": "TR-007", "nombre": "Camila Castro"},
    {"numero": "573119548001", "usuario_id": "USR-00023", "troncal_id": "TR-003", "nombre": "Laura Ramirez"},
    {"numero": "573187801207", "usuario_id": "USR-00024", "troncal_id": "TR-008", "nombre": "Diego Montoya"},
    {"numero": "573235623525", "usuario_id": "USR-00025", "troncal_id": "TR-013", "nombre": "Santiago Hernandez"},
]


@dataclass
class Session:
    numero: str
    usuario_id: str
    troncal_id: str
    nombre: str
    ws: WebSocket
    active_call_id: str | None = None


@dataclass
class Call:
    call_id: str
    origen: str
    destino: str
    troncal_id: str
    state: str = "ringing"  # ringing | connected | ended
    started_at: float = field(default_factory=time.time)
    answered_at: float | None = None
    offline_task: asyncio.Task | None = None


sessions: dict[str, Session] = {}
calls: dict[str, Call] = {}
_overflow_seq = 0

app = FastAPI(title="AntiSpam Phone Simulator")


# ------------------------------------------------------------------
# Utilidades de red y presencia
# ------------------------------------------------------------------
def _asignar_telefono(ws: WebSocket) -> Session:
    global _overflow_seq
    for entry in PHONE_POOL:
        if entry["numero"] not in sessions:
            s = Session(ws=ws, **entry)
            sessions[s.numero] = s
            return s

    while True:
        _overflow_seq += 1
        numero = f"5730099{_overflow_seq:05d}"
        if numero not in sessions:
            s = Session(
                numero=numero,
                usuario_id=f"USR-SIM-{_overflow_seq:03d}",
                troncal_id="TR-001",
                nombre=f"Invitado {_overflow_seq}",
                ws=ws,
            )
            sessions[numero] = s
            return s


def _lista_en_linea(excluir: str | None = None) -> list[dict]:
    return [
        {
            "numero": s.numero,
            "nombre": s.nombre,
            "estado": "busy" if s.active_call_id else "idle",
        }
        for s in sessions.values()
        if s.numero != excluir
    ]


async def _enviar(numero: str, payload: dict) -> None:
    session = sessions.get(numero)
    if not session:
        return
    try:
        await session.ws.send_json(payload)
    except Exception:
        pass


async def _broadcast_presence() -> None:
    for num in list(sessions.keys()):
        await _enviar(num, {"type": "presence", "online": _lista_en_linea(excluir=num)})


# ------------------------------------------------------------------
# Integracion HTTP con AntiSpam API
# ------------------------------------------------------------------
async def _api_validar(origen: str, destino: str, troncal_id: str) -> tuple[dict, float]:
    t0 = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.post(
                f"{ANTISPAM_API_URL}/api/llamadas/validar",
                json={"origen": origen, "destino": destino, "troncal_id": troncal_id},
            )
            latency_ms = round((time.perf_counter() - t0) * 1000, 1)
            if r.status_code == 200:
                return r.json(), latency_ms
            return {"decision": "PERMITIR", "motivo": f"API_HTTP_{r.status_code}", "ttl_restante": None}, latency_ms
    except Exception as exc:
        latency_ms = round((time.perf_counter() - t0) * 1000, 1)
        log.warning("Error llamando /validar: %s", exc)
        return {"decision": "PERMITIR", "motivo": "API_NO_DISPONIBLE", "ttl_restante": None}, latency_ms


async def _api_reputacion(numero: str) -> dict | None:
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.get(f"{ANTISPAM_API_URL}/api/reputacion/{numero}")
            if r.status_code == 200:
                return r.json()
    except Exception:
        pass
    return None


async def _api_guardar_cdr(
    origen: str,
    destino: str,
    troncal_id: str,
    duracion_segundos: int,
    estado_contestacion: str,
) -> dict | None:
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.post(
                f"{ANTISPAM_API_URL}/api/llamadas/cdr",
                json={
                    "origen": origen,
                    "destino": destino,
                    "troncal_id": troncal_id,
                    "duracion_segundos": duracion_segundos,
                    "estado_contestacion": estado_contestacion,
                    "resultado_validacion": "PERMITIDO",
                    "tipo_llamada": "NORMAL",
                },
            )
            if r.status_code in (200, 201):
                return r.json()
            log.warning("Error guardando CDR (%s): %s", r.status_code, r.text)
    except Exception as exc:
        log.warning("Error llamando /cdr: %s", exc)
    return None


# ------------------------------------------------------------------
# Flujo de llamadas
# ------------------------------------------------------------------
async def _finalizar_llamada(call_id: str, reason: str, ended_by: str | None = None) -> None:
    call = calls.pop(call_id, None)
    if not call or call.state == "ended":
        return
    call.state = "ended"

    if call.offline_task and not call.offline_task.done():
        current = asyncio.current_task()
        if call.offline_task is not current:
            call.offline_task.cancel()

    for num in (call.origen, call.destino):
        s = sessions.get(num)
        if s and s.active_call_id == call_id:
            s.active_call_id = None

    answered = call.answered_at is not None
    duracion = max(1, int(time.time() - call.answered_at)) if answered else 0
    estado_contestacion = "CONTESTADA" if answered else "NO_CONTESTADA"

    payload = {
        "type": "call_ended",
        "call_id": call_id,
        "origen": call.origen,
        "destino": call.destino,
        "reason": reason,
        "ended_by": ended_by,
        "duracion_segundos": duracion,
        "estado_contestacion": estado_contestacion,
    }
    await _enviar(call.origen, payload)
    await _enviar(call.destino, payload)
    await _broadcast_presence()

    # No registrar CDR extra cuando el destino estaba ocupado
    if reason != "BUSY":
        cdr_res = await _api_guardar_cdr(
            call.origen, call.destino, call.troncal_id, duracion, estado_contestacion
        )
        if cdr_res:
            cdr_event = {
                "type": "cdr_saved",
                "call_id": call_id,
                "origen": call.origen,
                "destino": call.destino,
                "duracion_segundos": duracion,
                "estado_contestacion": estado_contestacion,
                **cdr_res,
            }
            await _enviar(call.origen, cdr_event)
            await _enviar(call.destino, cdr_event)


async def _timeout_offline(call_id: str) -> None:
    try:
        await asyncio.sleep(3.0)
        await _finalizar_llamada(call_id, reason="NO_ANSWER")
    except asyncio.CancelledError:
        pass


async def _manejar_dial(caller: Session, destino: str) -> None:
    destino = str(destino or "").strip()
    if not destino or not destino.isdigit() or not (8 <= len(destino) <= 15):
        await _enviar(caller.numero, {"type": "error", "detail": "Numero destino invalido (8-15 digitos)"})
        return
    if destino == caller.numero:
        await _enviar(caller.numero, {"type": "error", "detail": "No puedes llamarte a ti mismo"})
        return
    if caller.active_call_id:
        await _enviar(caller.numero, {"type": "error", "detail": "Ya estas en una llamada"})
        return

    validacion, latency_ms = await _api_validar(caller.numero, destino, caller.troncal_id)
    if validacion.get("decision") == "BLOQUEAR":
        await _enviar(
            caller.numero,
            {
                "type": "call_blocked",
                "destino": destino,
                "motivo": validacion.get("motivo"),
                "ttl_restante": validacion.get("ttl_restante"),
                "latency_ms": latency_ms,
            },
        )
        await _enviar(
            destino,
            {
                "type": "shield_blocked",
                "origen": caller.numero,
                "nombre_origen": caller.nombre,
                "motivo": validacion.get("motivo"),
                "latency_ms": latency_ms,
            },
        )
        return

    reputacion = await _api_reputacion(caller.numero)
    callee = sessions.get(destino)
    if callee and callee.active_call_id:
        await _enviar(
            caller.numero,
            {
                "type": "call_ended",
                "call_id": None,
                "origen": caller.numero,
                "destino": destino,
                "reason": "BUSY",
                "duracion_segundos": 0,
                "estado_contestacion": "NO_CONTESTADA",
            },
        )
        return

    call_id = f"CALL-{uuid.uuid4().hex[:8].upper()}"
    call = Call(
        call_id=call_id,
        origen=caller.numero,
        destino=destino,
        troncal_id=caller.troncal_id,
    )
    calls[call_id] = call
    caller.active_call_id = call_id

    if callee:
        callee.active_call_id = call_id
        await _broadcast_presence()
        await _enviar(
            caller.numero,
            {
                "type": "ringing_out",
                "call_id": call_id,
                "destino": destino,
                "nombre_destino": callee.nombre,
                "latency_ms": latency_ms,
            },
        )
        await _enviar(
            destino,
            {
                "type": "incoming_call",
                "call_id": call_id,
                "origen": caller.numero,
                "nombre_origen": caller.nombre,
                "reputacion": reputacion,
                "latency_ms": latency_ms,
            },
        )
    else:
        await _broadcast_presence()
        await _enviar(
            caller.numero,
            {
                "type": "ringing_out",
                "call_id": call_id,
                "destino": destino,
                "nombre_destino": "Linea externa (sin sesion)",
                "latency_ms": latency_ms,
            },
        )
        call.offline_task = asyncio.create_task(_timeout_offline(call_id))


async def _manejar_accept(callee: Session, call_id: str) -> None:
    call = calls.get(call_id)
    if not call or call.destino != callee.numero or call.state != "ringing":
        return
    call.state = "connected"
    call.answered_at = time.time()
    payload = {
        "type": "call_connected",
        "call_id": call_id,
        "origen": call.origen,
        "destino": call.destino,
    }
    await _enviar(call.origen, payload)
    await _enviar(call.destino, payload)


async def _manejar_hangup(session: Session, call_id: str | None) -> None:
    cid = call_id or session.active_call_id
    if not cid:
        return
    call = calls.get(cid)
    if not call or session.numero not in (call.origen, call.destino):
        return
    reason = "REJECTED" if (call.state == "ringing" and session.numero == call.destino) else "HANGUP"
    await _finalizar_llamada(cid, reason=reason, ended_by=session.numero)


# ------------------------------------------------------------------
# WebSocket y endpoints HTTP del simulador
# ------------------------------------------------------------------
@app.websocket("/ws")
async def websocket_phone(ws: WebSocket):
    await ws.accept()
    session = _asignar_telefono(ws)
    log.info("Conectado %s (%s)", session.numero, session.nombre)
    try:
        await _enviar(
            session.numero,
            {
                "type": "assigned",
                "numero": session.numero,
                "usuario_id": session.usuario_id,
                "troncal_id": session.troncal_id,
                "nombre": session.nombre,
                "online": _lista_en_linea(excluir=session.numero),
            },
        )
        await _broadcast_presence()

        while True:
            msg = await ws.receive_json()
            tipo = msg.get("type")
            if tipo == "dial":
                await _manejar_dial(session, msg.get("destino", ""))
            elif tipo == "accept":
                await _manejar_accept(session, msg.get("call_id", ""))
            elif tipo == "hangup":
                await _manejar_hangup(session, msg.get("call_id"))
    except WebSocketDisconnect:
        pass
    finally:
        if session.active_call_id:
            await _finalizar_llamada(session.active_call_id, reason="DISCONNECTED", ended_by=session.numero)
        sessions.pop(session.numero, None)
        log.info("Desconectado y liberado %s", session.numero)
        await _broadcast_presence()


class ReportePayload(BaseModel):
    victima: str
    numero_reportado: str
    reportante_usuario_id: str
    categoria: str
    comentario: str = "Reportado desde simulador telefonico"


class ApelacionPayload(BaseModel):
    numero: str
    usuario_id: str
    motivo: str
    evidencia_url: str = ""
    evidencia_descripcion: str = "Solicitado desde simulador telefonico"


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/sim/health")
async def sim_health():
    api_status = None
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(f"{ANTISPAM_API_URL}/api/health")
            api_status = r.json() if r.status_code == 200 else {"status": r.status_code}
    except Exception as exc:
        api_status = {"error": str(exc)}
    return {
        "simulator": "OK",
        "connected_phones": len(sessions),
        "antispam_api_url": ANTISPAM_API_URL,
        "antispam_health": api_status,
    }


@app.get("/sim/reputacion/{numero}")
async def proxy_reputacion(numero: str):
    async with httpx.AsyncClient(timeout=10.0) as client:
        r = await client.get(f"{ANTISPAM_API_URL}/api/reputacion/{numero}")
    if r.status_code >= 400:
        raise HTTPException(status_code=r.status_code, detail=r.text)
    return r.json()


@app.post("/sim/reportar", status_code=201)
async def proxy_reportar(datos: ReportePayload):
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(f"{ANTISPAM_API_URL}/api/reportes", json=datos.model_dump())
    if r.status_code >= 400:
        raise HTTPException(status_code=r.status_code, detail=r.json().get("detail", r.text))
    return r.json()


@app.post("/sim/apelar", status_code=201)
async def proxy_apelar(datos: ApelacionPayload):
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(f"{ANTISPAM_API_URL}/api/apelaciones", json=datos.model_dump())
    if r.status_code >= 400:
        raise HTTPException(status_code=r.status_code, detail=r.json().get("detail", r.text))
    return r.json()
