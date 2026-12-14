# AntiSpam Phone Simulator

Simulador web de teléfono (sin audio) para probar en tiempo real el sistema **AntiSpam System** con varios usuarios conectados simultáneamente.

- Al abrir la página, cada usuario recibe un número telefónico real del dataset (`scripts/seed.py`).
- Al cerrar la pestaña o desconectarse, el número queda libre automáticamente.
- Cada llamada pasa primero por `POST /api/llamadas/validar` (Redis) antes de hacer sonar al destinatario, y al colgar guarda el CDR en `POST /api/llamadas/cdr` (Neo4j).

## Ejecución local

```bash
pip install -r requirements.txt
ANTISPAM_API_URL=https://antispam-system.onrender.com uvicorn server:app --host 0.0.0.0 --port 8080
```

Abre `http://localhost:8080` en 2 o más pestañas para simular llamadas entre usuarios.

## Despliegue en Render (Free Tier)

1. Sube esta carpeta a un repositorio de GitHub separado (o como servicio independiente).
2. Crea un **Web Service** en Render con runtime **Docker**.
3. Configura la variable de entorno:
   - `ANTISPAM_API_URL=https://antispam-system.onrender.com`
