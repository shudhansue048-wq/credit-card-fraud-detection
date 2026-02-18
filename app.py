# app.py

import asyncio
import websockets
import json
import sqlite3
import random
from datetime import datetime, timezone

# --- CONFIGURATION & MOCK DATA ---
SIMULATION_SPEED_SECONDS = 2
USERS = ['Rohan Sharma', 'Priya Patel', 'Amit Singh', 'Sneha Reddy', 'Sudhanshu Pandey']
LOCATIONS = {
    "normal": ['Mumbai', 'Delhi', 'Bangalore', 'Pune', 'Chennai', 'Hyderabad'],
    "highRisk": ['Foreign ATM', 'Remote Village', 'Unknown Cafe']
}
CONNECTED_CLIENTS = set()
TRANSACTION_COUNTER = 0

# --- DATABASE SETUP ---
def init_db():
    """Initializes the SQLite database and creates the transactions table."""
    conn = sqlite3.connect('fraud_data.db')
    cursor = conn.cursor()
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS transactions (
            id INTEGER PRIMARY KEY,
            user TEXT NOT NULL,
            amount REAL NOT NULL,
            location TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            risk_score INTEGER NOT NULL,
            is_fraud BOOLEAN NOT NULL
        )
    ''')
    # Get the last transaction ID to continue the sequence
    global TRANSACTION_COUNTER
    cursor.execute('SELECT MAX(id) FROM transactions')
    last_id = cursor.fetchone()[0]
    if last_id:
        TRANSACTION_COUNTER = last_id
        
    conn.commit()
    conn.close()
    print("Database initialized successfully.")

def save_transaction(tx):
    """Saves a transaction dictionary to the database."""
    conn = sqlite3.connect('fraud_data.db')
    cursor = conn.cursor()
    cursor.execute('''
        INSERT INTO transactions (id, user, amount, location, timestamp, risk_score, is_fraud)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', (tx['id'], tx['user'], tx['amount'], tx['location'], tx['timestamp'], tx['risk_score'], tx['is_fraud']))
    conn.commit()
    conn.close()

# --- RISK SCORING & TRANSACTION GENERATION (Moved from JS to Python) ---
def calculate_risk(tx):
    """Calculates the risk score for a given transaction."""
    score = 0
    if tx['amount'] > 1000: score += 40
    elif tx['amount'] > 500: score += 20
    
    if tx['location'] in LOCATIONS["highRisk"]: score += 50
    
    hour = datetime.fromisoformat(tx['timestamp'].replace('Z', '+00:00')).hour
    if hour < 6 or hour > 22: score += 20
    
    return min(score, 100)

def generate_transaction():
    """Generates a new mock transaction."""
    global TRANSACTION_COUNTER
    TRANSACTION_COUNTER += 1
    
    # Special hardcoded case for Sudhanshu
    if TRANSACTION_COUNTER == 3:
        return {
            "id": TRANSACTION_COUNTER,
            "user": "Sudhanshu Pandey",
            "amount": 3500.00,
            "location": "Foreign ATM",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

    is_high_risk_category = random.random() < 0.2
    user = random.choice(USERS)
    
    if is_high_risk_category:
        location = random.choice(LOCATIONS["highRisk"])
        amount = random.uniform(500.0, 2500.0)
    else:
        location = random.choice(LOCATIONS["normal"])
        amount = random.uniform(10.0, 300.0)
        
    return {
        "id": TRANSACTION_COUNTER,
        "user": user,
        "amount": round(amount, 2),
        "location": location,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

# --- WEBSOCKET SERVER LOGIC ---
async def producer():
    """The main loop to generate and broadcast transactions."""
    while True:
        # Generate a new transaction and process it
        new_tx = generate_transaction()
        new_tx['risk_score'] = calculate_risk(new_tx)
        new_tx['is_fraud'] = new_tx['risk_score'] > 75
        
        # Save to database
        save_transaction(new_tx)
        
        # If there are connected clients, send them the new data
        if CONNECTED_CLIENTS:
            message = json.dumps(new_tx)
            # Use asyncio.gather for concurrent sending
            await asyncio.gather(
                *[client.send(message) for client in CONNECTED_CLIENTS]
            )
            print(f"Sent transaction #{new_tx['id']} to {len(CONNECTED_CLIENTS)} client(s).")
        
        await asyncio.sleep(SIMULATION_SPEED_SECONDS)


async def handler(websocket):
    """Handles new WebSocket connections."""
    print(f"Client connected from {websocket.remote_address}")
    CONNECTED_CLIENTS.add(websocket)
    try:
        # Keep the connection open and listen for messages (if any)
        async for message in websocket:
            pass
    except websockets.ConnectionClosed:
        print(f"Client disconnected from {websocket.remote_address}")
    finally:
        CONNECTED_CLIENTS.remove(websocket)


async def main():
    """Starts the WebSocket server and the transaction producer."""
    init_db()
    server = await websockets.serve(handler, "localhost", 8765)
    print("WebSocket server started on ws://localhost:8765")
    await producer() # This will run forever

if __name__ == "__main__":
    asyncio.run(main())
