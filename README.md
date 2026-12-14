# AntiSpam Phone Simulator

Simulador web de teléfono (sin audio) para probar en tiempo real el sistema **AntiSpam System** con varios usuarios conectados simultáneamente.

- **Simulador en vivo:** https://antispam-phone-sim.onrender.com
- **API AntiSpam (Swagger):** https://antispam-system.onrender.com/docs

## Cómo funciona

1. **Asignación y liberación automática:** al abrir la página, el servidor WebSocket (`/ws`) asigna una línea real del dataset semilla (`scripts/seed.py`). Al cerrar la pestaña o desconectarse, el número queda libre de inmediato.
2. **Validación en tiempo real (RF-02):** antes de hacer sonar el teléfono destino, el simulador consulta `POST /api/llamadas/validar` (Redis):
   - Si responde `BLOQUEAR`, muestra el motivo y TTL al llamante y registra el bloqueo en el destino **sin timbrar**.
   - Si responde `PERMITIR`, consulta la reputación del origen (`GET /api/reputacion/{origen}`) y hace sonar al destinatario con su `spam_score`.
3. **Persistencia de CDRs (RF-01, RF-03, RF-09):** al colgar o rechazar, envía `POST /api/llamadas/cdr` con la duración real y el estado (`CONTESTADA` / `NO_CONTESTADA`). Llamadas `< 5s` alimentan el detector de ráfagas.
4. **Reportes y apelaciones en vivo (RF-04, RF-13):** desde la interfaz se puede reportar cualquier llamada recibida o radicar una apelación cuando una línea es bloqueada.

---

## Pruebas unitarias (`test_server.py`)

Verifican en local (con mocks HTTP) la asignación/liberación de números al desconectar, el flujo completo de llamada permitida + guardado de CDR, y el bloqueo sin timbrar al destino:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt pytest
.venv/bin/pytest test_server.py -v
```

---

## Pruebas en vivo contra el sistema desplegado (`demo_ataques.py`)

El script `demo_ataques.py` se conecta como un teléfono más al simulador en Render y ejecuta escenarios reales contra la API AntiSpam (AuraDB + Upstash Redis).

> Para los escenarios de llamada (`normal`, `spammer`, `rafaga`, `rate-limit`, `apelacion`), abre primero https://antispam-phone-sim.onrender.com en tu navegador para que haya un teléfono conectado como destino (o pasa `--target <numero>`).

| Escenario | Comando | Qué demuestra (RF) | Resultado esperado |
|-----------|---------|--------------------|--------------------|
| `normal` | `.venv/bin/python demo_ataques.py normal` | RF-01, RF-02 | Timbra en tu navegador; al contestar y colgar (6 s) guarda el CDR `CONTESTADA`. |
| `spammer` | `.venv/bin/python demo_ataques.py spammer` | RF-04, RF-05, RF-10, RF-11, RF-12 | Envía 3 reportes `FRAUDE_SUPLANTACION` hasta superar el umbral (`FRAUDULENTA`), inyecta `bloqueo:{numero}` en Redis y propaga sospecha a vecinos. Al llamar, es bloqueado sin timbrar. |
| `rafaga` | `.venv/bin/python demo_ataques.py rafaga` | RF-09 | Envía 10 CDRs ultracortos (`2 s`) disparando `alerta_rafaga: true` y recalculando el score. Luego llama mostrando alerta `SOSPECHOSA`. |
| `rate-limit` | `.venv/bin/python demo_ataques.py rate-limit` | RF-15, RF-16, RF-17 | Dispara 31 validaciones/min hasta activar `RATE_LIMIT` y poner la línea en `cuarentena` (30 min). Al llamar, es bloqueado. |
| `apelacion` | `.venv/bin/python demo_ataques.py apelacion --numero 573165707197` | RF-13, RF-14 | Radica apelación (`PENDIENTE`), la aprueba (`APROBADA`), limpia Redis, agrega `whitelist:{numero}`, restaura score a `0.0` y permite la llamada por `WHITELIST`. |
| `reportes` | `.venv/bin/python demo_ataques.py reportes` | RF-18 .. RF-22 | Consulta los 5 reportes operativos y analíticos de grafos y muestra sus resúmenes. |

Opciones disponibles: `--sim-url`, `--api-url`, `--target`, `--numero`.

---

## Ejecución local y despliegue

### Local
```bash
ANTISPAM_API_URL=https://antispam-system.onrender.com .venv/bin/uvicorn server:app --host 0.0.0.0 --port 8080
```

### Render (Free Tier)
Incluye `Dockerfile` y `render.yaml` listos para despliegue con un clic (Blueprint) apuntando a `https://antispam-system.onrender.com`.
