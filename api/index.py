from fastapi import FastAPI
from mangum import Mangum  # Para adaptarlo a serverless

app = FastAPI()

@app.get("/")
def root():
    return {"status": "ok"}

handler = Mangum(app)
