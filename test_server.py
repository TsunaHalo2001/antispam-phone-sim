"""Pruebas del simulador telefonico WebSocket."""
import pytest
from fastapi.testclient import TestClient

import server


@pytest.fixture(autouse=True)
def limpiar_estado():
    server.sessions.clear()
    server.calls.clear()
    server._overflow_seq = 0
    yield
    server.sessions.clear()
    server.calls.clear()


def _recibir_hasta(ws, tipo):
    for _ in range(10):
        msg = ws.receive_json()
        if msg.get("type") == tipo:
            return msg
    raise AssertionError(f"No llego mensaje tipo {tipo}")


def test_asignacion_y_liberacion_de_numeros():
    cliente = TestClient(server.app)
    with cliente.websocket_connect("/ws") as ws1:
        m1 = _recibir_hasta(ws1, "assigned")
        assert m1["numero"] == server.PHONE_POOL[0]["numero"]

        with cliente.websocket_connect("/ws") as ws2:
            m2 = _recibir_hasta(ws2, "assigned")
            assert m2["numero"] == server.PHONE_POOL[1]["numero"]
            assert len(m2["online"]) == 1

    # Al cerrar ws1 y ws2, los numeros quedan libres y se reasignan desde el inicio
    with cliente.websocket_connect("/ws") as ws3:
        m3 = _recibir_hasta(ws3, "assigned")
        assert m3["numero"] == server.PHONE_POOL[0]["numero"]


def test_llamada_permitida_contesta_y_cuelga_guarda_cdr(monkeypatch):
    cdrs_enviados = []

    async def fake_validar(origen, destino, troncal_id):
        return {"decision": "PERMITIR", "motivo": "OK", "ttl_restante": None}, 4.2

    async def fake_rep(numero):
        return {"numero": numero, "estado": "LEGITIMA", "spam_score": 0.0}

    async def fake_cdr(origen, destino, troncal_id, duracion, estado):
        cdrs_enviados.append((origen, destino, duracion, estado))
        return {"cdr_id": "CDR-TEST1", "ultracortas_en_ventana": 1, "alerta_rafaga": False}

    monkeypatch.setattr(server, "_api_validar", fake_validar)
    monkeypatch.setattr(server, "_api_reputacion", fake_rep)
    monkeypatch.setattr(server, "_api_guardar_cdr", fake_cdr)

    cliente = TestClient(server.app)
    with cliente.websocket_connect("/ws") as ws1, cliente.websocket_connect("/ws") as ws2:
        m1 = _recibir_hasta(ws1, "assigned")
        m2 = _recibir_hasta(ws2, "assigned")

        ws1.send_json({"type": "dial", "destino": m2["numero"]})
        ring_out = _recibir_hasta(ws1, "ringing_out")
        ring_in = _recibir_hasta(ws2, "incoming_call")
        assert ring_out["call_id"] == ring_in["call_id"]

        ws2.send_json({"type": "accept", "call_id": ring_in["call_id"]})
        conn1 = _recibir_hasta(ws1, "call_connected")
        conn2 = _recibir_hasta(ws2, "call_connected")
        assert conn1["call_id"] == conn2["call_id"]

        ws1.send_json({"type": "hangup", "call_id": ring_in["call_id"]})
        end1 = _recibir_hasta(ws1, "call_ended")
        end2 = _recibir_hasta(ws2, "call_ended")
        assert end1["estado_contestacion"] == "CONTESTADA"
        assert end2["reason"] == "HANGUP"
        assert len(cdrs_enviados) == 1
        assert cdrs_enviados[0][0] == m1["numero"]
        assert cdrs_enviados[0][1] == m2["numero"]
        assert cdrs_enviados[0][3] == "CONTESTADA"


def test_llamada_bloqueada_no_timbra_al_destino(monkeypatch):
    async def fake_validar(origen, destino, troncal_id):
        return {"decision": "BLOQUEAR", "motivo": "BLOQUEO_TEMPORAL", "ttl_restante": 86400}, 3.1

    monkeypatch.setattr(server, "_api_validar", fake_validar)

    cliente = TestClient(server.app)
    with cliente.websocket_connect("/ws") as ws1, cliente.websocket_connect("/ws") as ws2:
        m1 = _recibir_hasta(ws1, "assigned")
        m2 = _recibir_hasta(ws2, "assigned")

        ws1.send_json({"type": "dial", "destino": m2["numero"]})
        blocked = _recibir_hasta(ws1, "call_blocked")
        assert blocked["motivo"] == "BLOQUEO_TEMPORAL"

        shield = _recibir_hasta(ws2, "shield_blocked")
        assert shield["origen"] == m1["numero"]
        assert len(server.calls) == 0
