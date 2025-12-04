from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List
from pymongo import MongoClient
from datetime import datetime
import hashlib
import asyncio
import os

app = FastAPI()

# ====================== CORS ===========================
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Permitir frontend desde cualquier origen
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ====================== MONGODB =======================
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb+srv://fati:Hola.123@proyecto.d1prvke.mongodb.net/?retryWrites=true&w=majority"
)
client = MongoClient(MONGO_URI)

db_users = client["proyecto"]["users"]
db_sensores = client["proyecto"]["sensores"]

# ====================== VARIABLES =====================
intervalo_actual = 10
websocket_connections: List[WebSocket] = []

# ====================== MODELOS ========================
class User(BaseModel):
    username: str
    password: str

class SensorData(BaseModel):
    temp: float
    hum: float
    intervalo: Optional[int] = None
    timestamp: Optional[str] = None

# ====================== LOGIN =========================
def hash_pass(password: str) -> str:
    return hashlib.sha256(password.encode()).hexdigest()

@app.post("/add_user")
async def add_user(user: User):
    if db_users.find_one({"username": user.username}):
        raise HTTPException(status_code=400, detail="Usuario ya existe")
    
    db_users.insert_one({
        "username": user.username,
        "hashed_password": hash_pass(user.password)
    })
    return {"status": "ok", "username": user.username}

@app.post("/login")
async def login(user: User):
    doc = db_users.find_one({"username": user.username})
    if not doc:
        raise HTTPException(status_code=401, detail="Usuario no encontrado")
    
    if doc["hashed_password"] != hash_pass(user.password):
        raise HTTPException(status_code=401, detail="Contraseña incorrecta")
    
    return {
        "status": "ok",
        "user": {"username": doc["username"]}
    }

@app.get("/users")
def get_users():
    users = list(db_users.find({}, {"_id": 0, "username": 1, "hashed_password": 1}))
    return users

# ====================== SENSOR ========================
@app.post("/api/datos")
async def recibir_datos(payload: SensorData):
    global intervalo_actual
    data = payload.dict()
    data["inserted_at"] = datetime.utcnow()

    if data.get("intervalo") is not None:
        intervalo_actual = data["intervalo"]

    db_sensores.insert_one(data)

    # Notificar a todos los clientes WebSocket conectados
    to_remove = []
    for ws in websocket_connections:
        try:
            await ws.send_json({
                "temp": data['temp'],
                "hum": data['hum'],
                "intervalo": intervalo_actual,
                "inserted_at": data["inserted_at"].isoformat()
            })
        except:
            to_remove.append(ws)
    for ws in to_remove:
        websocket_connections.remove(ws)

    return {"status": "ok", "intervalo_recibido": intervalo_actual}

@app.get("/api/ultimo")
def ultimo():
    doc = db_sensores.find_one(sort=[("inserted_at", -1)])
    if not doc:
        return {"temp": None, "hum": None, "intervalo": intervalo_actual}
    return {
        "temp": doc.get("temp"),
        "hum": doc.get("hum"),
        "intervalo": doc.get("intervalo", intervalo_actual),
        "inserted_at": doc.get("inserted_at").isoformat()
    }

@app.get("/api/datos")
def todos(limit: int = 50):
    cursor = db_sensores.find().sort("inserted_at", -1).limit(limit)
    result = []
    for doc in cursor:
        doc["_id"] = str(doc["_id"])
        if isinstance(doc.get("inserted_at"), datetime):
            doc["inserted_at"] = doc["inserted_at"].isoformat()
        result.append(doc)
    return result

@app.get("/api/intervalo")
def obtener_intervalo():
    return {"intervalo": intervalo_actual}

# ====================== WEBSOCKET =====================
@app.websocket("/ws/sensor")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    websocket_connections.append(ws)
    print("Nuevo cliente WebSocket conectado")
    try:
        while True:
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=30)
            except asyncio.TimeoutError:
                await ws.send_json({"type": "ping"})
    except WebSocketDisconnect:
        websocket_connections.remove(ws)
        print("Cliente WebSocket desconectado")
