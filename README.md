# AI DevOps Incident Response Agent

A local incident-response demo with a FastAPI/LangGraph backend and a Next.js
commander UI. The included incident data and rollback tool are simulations; no
production services are modified.

## Backend

```powershell
cd backend
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
# Optionally add a real GEMINI_API_KEY to .env; without one, deterministic mode is used.
uvicorn main:app --reload
```

The API is available at `http://localhost:8000`. The FastMCP tools can also be
served over stdio with `python mcp_server.py`.

## Frontend

In another terminal:

```powershell
cd frontend
npm install
Copy-Item .env.example .env.local
npm run dev
```

Open `http://localhost:3000`. Set `NEXT_PUBLIC_API_URL` in `.env.local` to use a
backend at a different address.
