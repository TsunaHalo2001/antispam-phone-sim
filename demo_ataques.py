"""
Runner de pruebas en vivo contra el simulador telefonico y la API AntiSpam.

Escenarios:
  normal      -> Llama al usuario conectado y espera que conteste/cuelgue
  spammer     -> Reporta la linea hasta volverla FRAUDULENTA y muestra el bloqueo
  rafaga      -> Envia 10 llamadas <5s (RF-09) y llama mostrando alerta SOSPECHOSA
  rate-limit  -> Dispara 31 validaciones/min (RF-15/16) hasta caer en cuarentena
  apelacion   -> Radica y aprueba apelacion (RF-13/14) -> vuelve a PERMITIR (WHITELIST)
  reportes    -> Consulta los 5 reportes operativos/analiticos (RF-18..RF-22)

Uso:
  python demo_ataques.py reportes
  python demo_ataques.py spammer
  python demo_ataques.py normal
"""
import argparse
import asyncio
import json
import uuid

import httpx
import websockets

DEFAULT_SIM = "https://antispam-phone-sim.onrender.com"
DEFAULT_API = "https://antispam-system.onrender.com"

VICTIMAS_DEMO = [
    "573187321474",
    "573243305700",
    "573166851696",
    "573119548001",
]


def _ws_url(sim_url: str) -> str:
    base = sim_url.rstrip("/")
    if base.startswith("https://"):
        return "wss://" + base[len("https://"):] + "/ws"
    if base.startswith("http://"):
        return "ws://" + base[len("http://"):] + "/ws"
    return base + "/ws"


def _elegir_destino(assigned: dict, target: str | None) -> str:
    if target:
        return target
    online = assigned.get("online") or []
    if not online:
        raise RuntimeError(
            "No hay ningun telefono conectado en el simulador. "
            "Abre https://antispam-phone-sim.onrender.com en el navegador o pasa --target."
        )
    return online[0]["numero"]


async def _conectar_y_asignar(ws_url: str):
    ws = await websockets.connect(ws_url, open_timeout=20)
    assigned = json.loads(await ws.recv())
    if assigned.get("type") != "assigned":
        raise RuntimeError(f"Respuesta inesperada al conectar: {assigned}")
    print(f"[SIM] Asignado: {assigned['numero']} ({assigned['nombre']}, {assigned['usuario_id']})")
    return ws, assigned


async def _esperar_eventos_llamada(ws, timeout_s: float = 20.0) -> None:
    try:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout_s)
            msg = json.loads(raw)
            t = msg.get("type")
            if t == "presence":
                continue
            print(f"[WS] {t}: {json.dumps(msg, ensure_ascii=False)}")
            if t in ("call_blocked", "call_ended", "cdr_saved", "error"):
                if t == "call_ended":
                    # Espera brevemente el cdr_saved si aplica
                    try:
                        raw2 = await asyncio.wait_for(ws.recv(), timeout=4.0)
                        m2 = json.loads(raw2)
                        if m2.get("type") == "cdr_saved":
                            print(f"[WS] cdr_saved: {json.dumps(m2, ensure_ascii=False)}")
                    except asyncio.TimeoutError:
                        pass
                break
            if t == "call_connected":
                print("[SIM] Llamada contestada! Esperando 6s antes de colgar...")
                await asyncio.sleep(6)
                await ws.send(json.dumps({"type": "hangup", "call_id": msg.get("call_id")}))
    except asyncio.TimeoutError:
        print("[SIM] Tiempo de espera agotado; colgando...")
        await ws.send(json.dumps({"type": "hangup", "call_id": None}))


async def escenario_normal(sim_url: str, target: str | None) -> None:
    ws, assigned = await _conectar_y_asignar(_ws_url(sim_url))
    try:
        destino = _elegir_destino(assigned, target)
        print(f"[NORMAL] Llamando a {destino}...")
        await ws.send(json.dumps({"type": "dial", "destino": destino}))
        await _esperar_eventos_llamada(ws, timeout_s=25.0)
    finally:
        await ws.close()


async def escenario_spammer(sim_url: str, api_url: str, target: str | None) -> str:
    ws, assigned = await _conectar_y_asignar(_ws_url(sim_url))
    numero = assigned["numero"]
    try:
        destino = _elegir_destino(assigned, target)
        async with httpx.AsyncClient(timeout=15.0) as client:
            for i in range(3):
                r = await client.post(
                    f"{api_url}/api/reportes",
                    json={
                        "victima": VICTIMAS_DEMO[i],
                        "numero_reportado": numero,
                        "reportante_usuario_id": f"USR-DEMO-{uuid.uuid4().hex[:6].upper()}",
                        "categoria": "FRAUDE_SUPLANTACION",
                        "comentario": "Prueba en vivo: suplantacion bancaria",
                    },
                )
                data = r.json()
                rep = data.get("reputacion", {})
                print(
                    f"[REPORTE {i+1}/3] HTTP {r.status_code} -> "
                    f"estado={rep.get('estado')} score={rep.get('spam_score')} "
                    f"bloqueado_redis={rep.get('bloqueado_en_redis')} "
                    f"propagadas={rep.get('lineas_propagadas')}"
                )
        print(f"[SPAMMER] Intentando llamar a {destino} (debe bloquearse en Redis sin timbrar)...")
        await ws.send(json.dumps({"type": "dial", "destino": destino}))
        await _esperar_eventos_llamada(ws, timeout_s=10.0)
        return numero
    finally:
        await ws.close()


async def escenario_rafaga(sim_url: str, api_url: str, target: str | None) -> None:
    ws, assigned = await _conectar_y_asignar(_ws_url(sim_url))
    numero = assigned["numero"]
    troncal = assigned["troncal_id"]
    try:
        destino = _elegir_destino(assigned, target)
        async with httpx.AsyncClient(timeout=15.0) as client:
            for i in range(10):
                r = await client.post(
                    f"{api_url}/api/llamadas/cdr",
                    json={
                        "origen": numero,
                        "destino": VICTIMAS_DEMO[i % len(VICTIMAS_DEMO)],
                        "troncal_id": troncal,
                        "duracion_segundos": 2,
                        "estado_contestacion": "CONTESTADA",
                        "resultado_validacion": "PERMITIDO",
                        "tipo_llamada": "ROBOCALL",
                    },
                )
                d = r.json()
                if d.get("alerta_rafaga") or i in (0, 9):
                    print(
                        f"[CDR {i+1}/10] ultracortas={d.get('ultracortas_en_ventana')} "
                        f"alerta_rafaga={d.get('alerta_rafaga')}"
                    )
            await asyncio.sleep(1.5)
            rep = (await client.get(f"{api_url}/api/reputacion/{numero}")).json()
            print(f"[REPUTACION] estado={rep.get('estado')} score={rep.get('spam_score')}")

        print(f"[RAFAGA] Llamando a {destino} (debe mostrar alerta SOSPECHOSA al recibir)...")
        await ws.send(json.dumps({"type": "dial", "destino": destino}))
        await _esperar_eventos_llamada(ws, timeout_s=12.0)
    finally:
        await ws.close()


async def escenario_rate_limit(sim_url: str, api_url: str, target: str | None) -> None:
    ws, assigned = await _conectar_y_asignar(_ws_url(sim_url))
    numero = assigned["numero"]
    troncal = assigned["troncal_id"]
    try:
        destino = _elegir_destino(assigned, target)
        async with httpx.AsyncClient(timeout=15.0) as client:
            for i in range(1, 32):
                r = await client.post(
                    f"{api_url}/api/llamadas/validar",
                    json={"origen": numero, "destino": destino, "troncal_id": troncal},
                )
                d = r.json()
                if i in (1, 30, 31) or d.get("decision") == "BLOQUEAR":
                    print(f"[VALIDAR {i}/31] decision={d.get('decision')} motivo={d.get('motivo')} ttl={d.get('ttl_restante')}")
                if d.get("decision") == "BLOQUEAR":
                    break
        print(f"[RATE-LIMIT] Intentando llamar a {destino} por el simulador (debe caer en CUARENTENA)...")
        await ws.send(json.dumps({"type": "dial", "destino": destino}))
        await _esperar_eventos_llamada(ws, timeout_s=10.0)
    finally:
        await ws.close()


async def escenario_apelacion(sim_url: str, api_url: str, target: str | None, numero_override: str | None) -> None:
    ws, assigned = await _conectar_y_asignar(_ws_url(sim_url))
    numero = numero_override or assigned["numero"]
    usuario_id = assigned["usuario_id"]
    try:
        destino = _elegir_destino(assigned, target)
        async with httpx.AsyncClient(timeout=15.0) as client:
            r_ap = await client.post(
                f"{api_url}/api/apelaciones",
                json={
                    "numero": numero,
                    "usuario_id": usuario_id,
                    "motivo": "Linea corporativa verificada en demo en vivo",
                    "evidencia_descripcion": "Certificado de prueba demo",
                },
            )
            print(f"[APELAR] HTTP {r_ap.status_code}: {r_ap.json()}")
            if r_ap.status_code == 201:
                aid = r_ap.json()["apelacion_id"]
                r_res = await client.put(
                    f"{api_url}/api/apelaciones/{aid}/resolver",
                    json={
                        "decision": "APROBADA",
                        "responsable_id": "ADMIN-DEMO",
                        "justificacion": "Aprobada en prueba en vivo",
                    },
                )
                print(f"[RESOLVER] HTTP {r_res.status_code}: estado={r_res.json().get('estado')}")
            v = (
                await client.post(
                    f"{api_url}/api/llamadas/validar",
                    json={"origen": numero, "destino": destino, "troncal_id": assigned["troncal_id"]},
                )
            ).json()
            print(f"[VALIDAR POST-APELACION] {v}")
        print(f"[APELACION] Llamando a {destino} (ahora debe pasar por WHITELIST)...")
        await ws.send(json.dumps({"type": "dial", "destino": destino}))
        await _esperar_eventos_llamada(ws, timeout_s=12.0)
    finally:
        await ws.close()


async def escenario_reportes(api_url: str) -> None:
    rutas = [
        ("RF-18 Cuarentena/Reputacion", "/api/reportes-operativos/cuarentena-reputacion?limite=5"),
        ("RF-19 Impacto", "/api/reportes-operativos/impacto"),
        ("RF-20 Rango Fechas", "/api/reportes-operativos/rango-fechas"),
        ("RF-21 Infraestructura", "/api/reportes-operativos/infraestructura?limit=3"),
        ("RF-22 Numeros Rotativos", "/api/reportes-operativos/numeros-rotativos?limit=5"),
    ]
    async with httpx.AsyncClient(timeout=25.0) as client:
        for nombre, ruta in rutas:
            r = await client.get(f"{api_url}{ruta}")
            print(f"\n=== {nombre} (HTTP {r.status_code}) ===")
            data = r.json()
            if "resumen" in data:
                print("resumen:", json.dumps(data["resumen"], ensure_ascii=False))
            elif "total" in data:
                print("total:", json.dumps(data["total"], ensure_ascii=False))
            elif isinstance(data, list):
                print(json.dumps(data[:2], ensure_ascii=False))
            else:
                preview = {k: (v[:2] if isinstance(v, list) else v) for k, v in data.items()}
                print(json.dumps(preview, ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser(description="Pruebas en vivo AntiSpam + Phone Simulator")
    parser.add_argument(
        "escenario",
        choices=["normal", "spammer", "rafaga", "rate-limit", "apelacion", "reportes"],
    )
    parser.add_argument("--sim-url", default=DEFAULT_SIM)
    parser.add_argument("--api-url", default=DEFAULT_API)
    parser.add_argument("--target", default=None, help="Numero destino (auto-detecta si se omite)")
    parser.add_argument("--numero", default=None, help="Numero a apelar (para escenario apelacion)")
    args = parser.parse_args()

    if args.escenario == "normal":
        asyncio.run(escenario_normal(args.sim_url, args.target))
    elif args.escenario == "spammer":
        asyncio.run(escenario_spammer(args.sim_url, args.api_url, args.target))
    elif args.escenario == "rafaga":
        asyncio.run(escenario_rafaga(args.sim_url, args.api_url, args.target))
    elif args.escenario == "rate-limit":
        asyncio.run(escenario_rate_limit(args.sim_url, args.api_url, args.target))
    elif args.escenario == "apelacion":
        asyncio.run(escenario_apelacion(args.sim_url, args.api_url, args.target, args.numero))
    elif args.escenario == "reportes":
        asyncio.run(escenario_reportes(args.api_url))


if __name__ == "__main__":
    main()
