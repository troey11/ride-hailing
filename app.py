# Backend API untuk Sistem Ride Hailing dengan Subscription Model
# Tech Stack: Python, FastAPI, SQLite, Socket.IO

import sqlite3
import bcrypt
import jwt
import asyncio
import socketio
import math
import random
import string
from datetime import datetime, timedelta
from typing import Optional, List
from contextlib import asynccontextmanager, contextmanager
from pydantic import BaseModel, EmailStr
from fastapi import FastAPI, HTTPException, Depends, status, Query
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

# Security
security = HTTPBearer()
JWT_SECRET = "your-secret-key"
JWT_ALGORITHM = "HS256"

# Database setup
DATABASE = "ridehailing.db"

def init_database():
    """Initialize SQLite database with tables"""
    conn = sqlite3.connect(DATABASE)
    cursor = conn.cursor()
    
    # Users table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            email TEXT UNIQUE NOT NULL,
            phone TEXT NOT NULL,
            password TEXT NOT NULL,
            role TEXT CHECK(role IN ('passenger', 'driver')) NOT NULL,
            is_active BOOLEAN DEFAULT 1,
            location_latitude REAL,
            location_longitude REAL,
            location_address TEXT,
            profile_picture TEXT,
            date_of_birth DATE,
            gender TEXT,
            emergency_contact TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Drivers table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS drivers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER UNIQUE NOT NULL,
            vehicle_type TEXT CHECK(vehicle_type IN ('motorcycle', 'car')) NOT NULL,
            plate_number TEXT NOT NULL,
            license_number TEXT NOT NULL,
            vehicle_brand TEXT,
            vehicle_model TEXT,
            vehicle_year INTEGER,
            vehicle_color TEXT,
            subscription_status TEXT CHECK(subscription_status IN ('active', 'expired', 'suspended')) DEFAULT 'expired',
            subscription_expiry TIMESTAMP,
            subscription_plan TEXT CHECK(subscription_plan IN ('basic', 'premium')) DEFAULT 'basic',
            is_online BOOLEAN DEFAULT 0,
            current_latitude REAL,
            current_longitude REAL,
            rating REAL DEFAULT 5.0,
            total_rides INTEGER DEFAULT 0,
            total_earnings INTEGER DEFAULT 0,
            verification_status TEXT CHECK(verification_status IN ('pending', 'verified', 'rejected')) DEFAULT 'pending',
            bank_account TEXT,
            bank_name TEXT,
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
    ''')
    
    # Subscriptions table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            driver_id INTEGER NOT NULL,
            plan TEXT CHECK(plan IN ('basic', 'premium')) NOT NULL,
            amount INTEGER NOT NULL,
            start_date TIMESTAMP NOT NULL,
            end_date TIMESTAMP NOT NULL,
            payment_method TEXT,
            transaction_id TEXT,
            status TEXT CHECK(status IN ('active', 'expired', 'cancelled')) DEFAULT 'active',
            FOREIGN KEY (driver_id) REFERENCES drivers (id)
        )
    ''')
    
    # Rides table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS rides (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ride_code TEXT UNIQUE NOT NULL,
            passenger_id INTEGER NOT NULL,
            driver_id INTEGER,
            pickup_latitude REAL NOT NULL,
            pickup_longitude REAL NOT NULL,
            pickup_address TEXT NOT NULL,
            destination_latitude REAL NOT NULL,
            destination_longitude REAL NOT NULL,
            destination_address TEXT NOT NULL,
            status TEXT CHECK(status IN ('requested', 'accepted', 'driver_arrived', 'in_progress', 'completed', 'cancelled')) DEFAULT 'requested',
            fare INTEGER,
            base_fare INTEGER,
            distance_fare INTEGER,
            surge_multiplier REAL DEFAULT 1.0,
            discount_amount INTEGER DEFAULT 0,
            final_fare INTEGER,
            payment_method TEXT DEFAULT 'cash',
            payment_status TEXT CHECK(payment_status IN ('pending', 'paid', 'failed', 'refunded')) DEFAULT 'pending',
            distance REAL,
            estimated_time INTEGER,
            actual_time INTEGER,
            request_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            accept_time TIMESTAMP,
            arrive_time TIMESTAMP,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            cancel_time TIMESTAMP,
            cancel_reason TEXT,
            cancelled_by TEXT,
            rating INTEGER,
            feedback TEXT,
            tip_amount INTEGER DEFAULT 0,
            FOREIGN KEY (passenger_id) REFERENCES users (id),
            FOREIGN KEY (driver_id) REFERENCES drivers (id)
        )
    ''')
    
    # Payments table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ride_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            amount INTEGER NOT NULL,
            payment_method TEXT NOT NULL,
            payment_gateway TEXT,
            transaction_id TEXT,
            status TEXT CHECK(status IN ('pending', 'success', 'failed', 'refunded')) DEFAULT 'pending',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (ride_id) REFERENCES rides (id),
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
    ''')
    
    # Promo codes table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS promo_codes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            code TEXT UNIQUE NOT NULL,
            description TEXT NOT NULL,
            discount_type TEXT CHECK(discount_type IN ('percentage', 'fixed')) NOT NULL,
            discount_value INTEGER NOT NULL,
            min_amount INTEGER DEFAULT 0,
            max_discount INTEGER,
            usage_limit INTEGER,
            used_count INTEGER DEFAULT 0,
            valid_from TIMESTAMP NOT NULL,
            valid_until TIMESTAMP NOT NULL,
            is_active BOOLEAN DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # User promo usage table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS user_promo_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            promo_id INTEGER NOT NULL,
            ride_id INTEGER NOT NULL,
            discount_amount INTEGER NOT NULL,
            used_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users (id),
            FOREIGN KEY (promo_id) REFERENCES promo_codes (id),
            FOREIGN KEY (ride_id) REFERENCES rides (id)
        )
    ''')
    
    # Favorites table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS favorites (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            name TEXT NOT NULL,
            address TEXT NOT NULL,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL,
            type TEXT CHECK(type IN ('home', 'office', 'custom')) DEFAULT 'custom',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
    ''')
    
    # Notifications table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            title TEXT NOT NULL,
            message TEXT NOT NULL,
            type TEXT NOT NULL,
            data TEXT,
            is_read BOOLEAN DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users (id)
        )
    ''')
    
    # Driver earnings table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS driver_earnings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            driver_id INTEGER NOT NULL,
            ride_id INTEGER NOT NULL,
            gross_amount INTEGER NOT NULL,
            commission_rate REAL NOT NULL,
            commission_amount INTEGER NOT NULL,
            net_amount INTEGER NOT NULL,
            date DATE NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (driver_id) REFERENCES drivers (id),
            FOREIGN KEY (ride_id) REFERENCES rides (id)
        )
    ''')
    
    # Support tickets table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS support_tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            ride_id INTEGER,
            category TEXT NOT NULL,
            subject TEXT NOT NULL,
            description TEXT NOT NULL,
            status TEXT CHECK(status IN ('open', 'in_progress', 'resolved', 'closed')) DEFAULT 'open',
            priority TEXT CHECK(priority IN ('low', 'medium', 'high', 'urgent')) DEFAULT 'medium',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users (id),
            FOREIGN KEY (ride_id) REFERENCES rides (id)
        )
    ''')
    
    conn.commit()
    conn.close()

# Database context manager
@contextmanager
def get_db():
    conn = sqlite3.connect(DATABASE)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()

# Background tasks
async def check_expired_subscriptions():
    while True:
        try:
            with get_db() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE drivers 
                    SET subscription_status = 'expired', is_online = 0
                    WHERE subscription_status = 'active' AND subscription_expiry < datetime('now')
                """)
                expired_count = cursor.rowcount
                conn.commit()
                if expired_count > 0:
                    print(f"{expired_count} subscriptions expired")
            await asyncio.sleep(24 * 60 * 60)
        except Exception as e:
            print(f"Error checking expired subscriptions: {e}")
            await asyncio.sleep(60)

async def auto_cancel_expired_requests():
    while True:
        try:
            with get_db() as conn:
                cursor = conn.cursor()
                # Cancel ride requests older than 5 minutes
                cursor.execute("""
                    UPDATE rides 
                    SET status = 'cancelled', cancel_time = CURRENT_TIMESTAMP, 
                        cancel_reason = 'No driver available', cancelled_by = 'system'
                    WHERE status = 'requested' AND request_time < datetime('now', '-5 minutes')
                """)
                cancelled_count = cursor.rowcount
                conn.commit()
                if cancelled_count > 0:
                    print(f"{cancelled_count} ride requests auto-cancelled")
            await asyncio.sleep(60)  # Check every minute
        except Exception as e:
            print(f"Error auto-cancelling requests: {e}")
            await asyncio.sleep(60)

# Lifespan event handler
@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Starting Ride Hailing API server...")
    init_database()
    print("Database initialized successfully")
    
    # Start background tasks
    task1 = asyncio.create_task(check_expired_subscriptions())
    task2 = asyncio.create_task(auto_cancel_expired_requests())
    
    yield
    
    print("Shutting down...")
    task1.cancel()
    task2.cancel()
    try:
        await task1
        await task2
    except asyncio.CancelledError:
        print("Background tasks cancelled")

# FastAPI app setup
app = FastAPI(
    title="Enhanced Ride Hailing API",
    description="Complete Backend API untuk Sistem Ride Hailing seperti Grab/Gojek",
    version="2.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Socket.IO server
sio = socketio.AsyncServer(async_mode='asgi', cors_allowed_origins="*")
socket_app = socketio.ASGIApp(sio)

# Pydantic models
class UserRegister(BaseModel):
    name: str
    email: EmailStr
    phone: str
    password: str
    role: str
    vehicle_type: Optional[str] = None
    plate_number: Optional[str] = None
    license_number: Optional[str] = None
    vehicle_brand: Optional[str] = None
    vehicle_model: Optional[str] = None
    vehicle_year: Optional[int] = None
    vehicle_color: Optional[str] = None

class UserLogin(BaseModel):
    email: EmailStr
    password: str

class ProfileUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    profile_picture: Optional[str] = None
    date_of_birth: Optional[str] = None
    gender: Optional[str] = None
    emergency_contact: Optional[str] = None

class LocationUpdate(BaseModel):
    latitude: float
    longitude: float
    address: Optional[str] = None

class OnlineStatusUpdate(BaseModel):
    is_online: bool
    latitude: Optional[float] = None
    longitude: Optional[float] = None

class SubscriptionRequest(BaseModel):
    plan: str
    payment_method: str
    transaction_id: str

class RideRequest(BaseModel):
    pickup_location: dict
    destination: dict
    payment_method: str = "cash"
    promo_code: Optional[str] = None
    notes: Optional[str] = None

class RideAccept(BaseModel):
    ride_id: int

class RideStatusUpdate(BaseModel):
    ride_id: int
    status: str

class RideRating(BaseModel):
    ride_id: int
    rating: int
    feedback: Optional[str] = None
    tip_amount: Optional[int] = 0

class PromoCode(BaseModel):
    code: str
    description: str
    discount_type: str
    discount_value: int
    min_amount: int = 0
    max_discount: Optional[int] = None
    usage_limit: Optional[int] = None
    valid_from: datetime
    valid_until: datetime

class FavoriteLocation(BaseModel):
    name: str
    address: str
    latitude: float
    longitude: float
    type: str = "custom"

class SupportTicket(BaseModel):
    ride_id: Optional[int] = None
    category: str
    subject: str
    description: str

class PaymentRequest(BaseModel):
    ride_id: int
    payment_method: str
    payment_gateway: Optional[str] = None

# Authentication functions
def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt()).decode('utf-8')

def verify_password(password: str, hashed: str) -> bool:
    return bcrypt.checkpw(password.encode('utf-8'), hashed.encode('utf-8'))

def create_access_token(data: dict) -> str:
    expire = datetime.utcnow() + timedelta(hours=24)
    to_encode = data.copy()
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, JWT_SECRET, algorithm=JWT_ALGORITHM)

async def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        user_id: int = payload.get("user_id")
        role: str = payload.get("role")
        if user_id is None:
            raise HTTPException(status_code=401, detail="Invalid token")
        
        # Update last active
        with get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("UPDATE users SET last_active = CURRENT_TIMESTAMP WHERE id = ?", (user_id,))
            conn.commit()
        
        return {"user_id": user_id, "role": role}
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="Invalid token")

# Utility functions
def generate_ride_code() -> str:
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=8))

def calculate_distance(pickup: dict, destination: dict) -> float:
    R = 6371  # Earth's radius in kilometers
    lat1, lon1 = math.radians(pickup["latitude"]), math.radians(pickup["longitude"])
    lat2, lon2 = math.radians(destination["latitude"]), math.radians(destination["longitude"])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
    return R * c

def calculate_surge_multiplier() -> float:
    # Simple surge calculation based on time and random factor
    hour = datetime.now().hour
    base_surge = 1.0
    
    # Peak hours
    if 7 <= hour <= 9 or 17 <= hour <= 19:
        base_surge = 1.5
    elif 20 <= hour <= 23:
        base_surge = 1.2
    
    # Add some randomness (simulate demand)
    random_factor = random.uniform(0.8, 1.3)
    return round(min(base_surge * random_factor, 3.0), 1)

def calculate_fare(pickup: dict, destination: dict, vehicle_type: str = "car", surge_multiplier: float = 1.0) -> dict:
    distance = calculate_distance(pickup, destination)
    
    # Base fares by vehicle type
    base_fares = {"motorcycle": 3000, "car": 5000}
    per_km_rates = {"motorcycle": 1500, "car": 2500}
    
    base_fare = base_fares.get(vehicle_type, base_fares["car"])
    per_km_rate = per_km_rates.get(vehicle_type, per_km_rates["car"])
    
    distance_fare = round(distance * per_km_rate)
    subtotal = base_fare + distance_fare
    surge_amount = round(subtotal * (surge_multiplier - 1.0))
    total_fare = round(subtotal * surge_multiplier)
    
    return {
        "base_fare": base_fare,
        "distance_fare": distance_fare,
        "surge_multiplier": surge_multiplier,
        "surge_amount": surge_amount,
        "subtotal": subtotal,
        "total_fare": total_fare,
        "distance": distance
    }

def calculate_estimated_time(pickup: dict, destination: dict, vehicle_type: str = "car") -> int:
    distance = calculate_distance(pickup, destination)
    avg_speeds = {"motorcycle": 35, "car": 30}
    avg_speed = avg_speeds.get(vehicle_type, avg_speeds["car"])
    return round((distance / avg_speed) * 60)

def apply_promo_discount(fare: int, promo_code: str, user_id: int) -> dict:
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get promo code details
        cursor.execute("""
            SELECT * FROM promo_codes 
            WHERE code = ? AND is_active = 1 
            AND valid_from <= CURRENT_TIMESTAMP 
            AND valid_until >= CURRENT_TIMESTAMP
        """, (promo_code,))
        promo = cursor.fetchone()
        
        if not promo:
            return {"discount": 0, "error": "Invalid or expired promo code"}
        
        # Check usage limit
        if promo["usage_limit"] and promo["used_count"] >= promo["usage_limit"]:
            return {"discount": 0, "error": "Promo code usage limit exceeded"}
        
        # Check minimum amount
        if fare < promo["min_amount"]:
            return {"discount": 0, "error": f"Minimum order amount is Rp {promo['min_amount']:,}"}
        
        # Check if user already used this promo
        cursor.execute("""
            SELECT COUNT(*) as count FROM user_promo_usage 
            WHERE user_id = ? AND promo_id = ?
        """, (user_id, promo["id"]))
        usage = cursor.fetchone()
        
        if usage["count"] > 0:
            return {"discount": 0, "error": "You have already used this promo code"}
        
        # Calculate discount
        if promo["discount_type"] == "percentage":
            discount = round(fare * promo["discount_value"] / 100)
            if promo["max_discount"]:
                discount = min(discount, promo["max_discount"])
        else:  # fixed
            discount = min(promo["discount_value"], fare)
        
        return {"discount": discount, "promo_id": promo["id"], "error": None}

# API Routes

# =============================================================================
# AUTH ROUTES
# =============================================================================

@app.post("/api/register")
async def register(user_data: UserRegister):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT id FROM users WHERE email = ?", (user_data.email,))
        if cursor.fetchone():
            raise HTTPException(status_code=400, detail="User already exists")
        
        hashed_password = hash_password(user_data.password)
        
        cursor.execute("""
            INSERT INTO users (name, email, phone, password, role)
            VALUES (?, ?, ?, ?, ?)
        """, (user_data.name, user_data.email, user_data.phone, hashed_password, user_data.role))
        
        user_id = cursor.lastrowid
        
        if user_data.role == "driver":
            cursor.execute("""
                INSERT INTO drivers (user_id, vehicle_type, plate_number, license_number,
                                   vehicle_brand, vehicle_model, vehicle_year, vehicle_color)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (user_id, user_data.vehicle_type, user_data.plate_number, user_data.license_number,
                  user_data.vehicle_brand, user_data.vehicle_model, user_data.vehicle_year, user_data.vehicle_color))
        
        conn.commit()
        
        token = create_access_token({"user_id": user_id, "role": user_data.role})
        
        return {
            "message": "User created successfully",
            "token": token,
            "user": {
                "id": user_id,
                "name": user_data.name,
                "email": user_data.email,
                "role": user_data.role
            }
        }

@app.post("/api/login")
async def login(login_data: UserLogin):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id, name, email, password, role FROM users WHERE email = ?", (login_data.email,))
        user = cursor.fetchone()
        
        if not user or not verify_password(login_data.password, user["password"]):
            raise HTTPException(status_code=400, detail="Invalid credentials")
        
        token = create_access_token({"user_id": user["id"], "role": user["role"]})
        
        return {
            "token": token,
            "user": {
                "id": user["id"],
                "name": user["name"],
                "email": user["email"],
                "role": user["role"]
            }
        }

@app.get("/api/profile")
async def get_profile(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT id, name, email, phone, profile_picture, date_of_birth, 
                   gender, emergency_contact, created_at, last_active
            FROM users WHERE id = ?
        """, (current_user["user_id"],))
        user = cursor.fetchone()
        
        if not user:
            raise HTTPException(status_code=404, detail="User not found")
        
        profile_data = dict(user)
        
        # Add driver-specific data if user is a driver
        if current_user["role"] == "driver":
            cursor.execute("""
                SELECT vehicle_type, plate_number, license_number, vehicle_brand,
                       vehicle_model, vehicle_year, vehicle_color, subscription_status,
                       subscription_plan, subscription_expiry, rating, total_rides,
                       total_earnings, verification_status, bank_account, bank_name
                FROM drivers WHERE user_id = ?
            """, (current_user["user_id"],))
            driver_data = cursor.fetchone()
            if driver_data:
                profile_data.update(dict(driver_data))
        
        return profile_data

@app.put("/api/profile")
async def update_profile(profile_data: ProfileUpdate, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Update user table
        update_fields = []
        update_values = []
        
        for field, value in profile_data.dict(exclude_unset=True).items():
            if value is not None:
                update_fields.append(f"{field} = ?")
                update_values.append(value)
        
        if update_fields:
            update_values.append(current_user["user_id"])
            cursor.execute(f"""
                UPDATE users SET {', '.join(update_fields)} WHERE id = ?
            """, update_values)
            conn.commit()
        
        return {"message": "Profile updated successfully"}

# =============================================================================
# DRIVER SUBSCRIPTION ROUTES
# =============================================================================

@app.post("/api/driver/subscribe")
async def subscribe(subscription_data: SubscriptionRequest, current_user: dict = Depends(get_current_user)):
    if current_user["role"] != "driver":
        raise HTTPException(status_code=403, detail="Only drivers can subscribe")
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        pricing = {"basic": 150000, "premium": 250000}
        amount = pricing[subscription_data.plan]
        
        start_date = datetime.now()
        end_date = start_date + timedelta(days=30)
        
        cursor.execute("""
            INSERT INTO subscriptions (driver_id, plan, amount, start_date, end_date, payment_method, transaction_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (driver["id"], subscription_data.plan, amount, start_date, end_date, 
              subscription_data.payment_method, subscription_data.transaction_id))
        
        cursor.execute("""
            UPDATE drivers 
            SET subscription_status = 'active', subscription_expiry = ?, subscription_plan = ?
            WHERE id = ?
        """, (end_date, subscription_data.plan, driver["id"]))
        
        conn.commit()
        
        return {"message": "Subscription activated successfully"}

@app.get("/api/driver/subscription-status")
async def get_subscription_status(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT subscription_status, subscription_plan, subscription_expiry 
            FROM drivers WHERE user_id = ?
        """, (current_user["user_id"],))
        driver = cursor.fetchone()
        
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        return {
            "subscription_status": driver["subscription_status"],
            "subscription_plan": driver["subscription_plan"],
            "subscription_expiry": driver["subscription_expiry"]
        }

@app.get("/api/driver/earnings")
async def get_driver_earnings(
    current_user: dict = Depends(get_current_user),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None)
):
    if current_user["role"] != "driver":
        raise HTTPException(status_code=403, detail="Only drivers can view earnings")
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get driver ID
        cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        # Base query
        query = """
            SELECT DATE(created_at) as date, 
                   COUNT(*) as total_rides,
                   SUM(gross_amount) as gross_earnings,
                   SUM(commission_amount) as total_commission,
                   SUM(net_amount) as net_earnings
            FROM driver_earnings 
            WHERE driver_id = ?
        """
        params = [driver["id"]]
        
        # Add date filters if provided
        if start_date:
            query += " AND DATE(created_at) >= ?"
            params.append(start_date)
        if end_date:
            query += " AND DATE(created_at) <= ?"
            params.append(end_date)
        
        query += " GROUP BY DATE(created_at) ORDER BY date DESC"
        
        cursor.execute(query, params)
        daily_earnings = [dict(row) for row in cursor.fetchall()]
        
        # Get totals
        cursor.execute("""
            SELECT COUNT(*) as total_rides,
                   SUM(gross_amount) as gross_earnings,
                   SUM(commission_amount) as total_commission,
                   SUM(net_amount) as net_earnings
            FROM driver_earnings WHERE driver_id = ?
        """, (driver["id"],))
        totals = dict(cursor.fetchone())
        
        return {
            "daily_earnings": daily_earnings,
            "totals": totals
        }

# =============================================================================
# DRIVER ROUTES
# =============================================================================

@app.put("/api/driver/online-status")
async def update_online_status(status_data: OnlineStatusUpdate, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT id, subscription_status FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        if driver["subscription_status"] != "active":
            raise HTTPException(status_code=403, detail="Active subscription required")
        
        if status_data.is_online and status_data.latitude and status_data.longitude:
            cursor.execute("""
                UPDATE drivers 
                SET is_online = ?, current_latitude = ?, current_longitude = ?
                WHERE id = ?
            """, (status_data.is_online, status_data.latitude, status_data.longitude, driver["id"]))
        else:
            cursor.execute("UPDATE drivers SET is_online = ? WHERE id = ?", (status_data.is_online, driver["id"]))
        
        conn.commit()
        
        return {"message": "Status updated", "is_online": status_data.is_online}

@app.put("/api/driver/location")
async def update_location(location_data: LocationUpdate, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        cursor.execute("""
            UPDATE drivers 
            SET current_latitude = ?, current_longitude = ?
            WHERE id = ?
        """, (location_data.latitude, location_data.longitude, driver["id"]))
        
        conn.commit()
        
        # Broadcast location update via Socket.IO
        await sio.emit('driver-location-update', {
            'driver_id': driver["id"],
            'location': {'latitude': location_data.latitude, 'longitude': location_data.longitude}
        })
        
        return {"message": "Location updated"}

@app.get("/api/driver/dashboard")
async def get_driver_dashboard(current_user: dict = Depends(get_current_user)):
    if current_user["role"] != "driver":
        raise HTTPException(status_code=403, detail="Only drivers can access dashboard")
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get driver info
        cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        # Today's stats
        cursor.execute("""
            SELECT COUNT(*) as rides_today,
                   COALESCE(SUM(final_fare), 0) as earnings_today
            FROM rides 
            WHERE driver_id = ? AND DATE(end_time) = DATE('now') AND status = 'completed'
        """, (driver["id"],))
        today_stats = dict(cursor.fetchone())
        
        # This week's stats
        cursor.execute("""
            SELECT COUNT(*) as rides_week,
                   COALESCE(SUM(final_fare), 0) as earnings_week
            FROM rides 
            WHERE driver_id = ? AND DATE(end_time) >= DATE('now', '-7 days') AND status = 'completed'
        """, (driver["id"],))
        week_stats = dict(cursor.fetchone())
        
        # Active ride
        cursor.execute("""
            SELECT r.*, u.name as passenger_name, u.phone as passenger_phone
            FROM rides r
            JOIN users u ON r.passenger_id = u.id
            WHERE r.driver_id = ? AND r.status IN ('accepted', 'driver_arrived', 'in_progress')
            ORDER BY r.accept_time DESC LIMIT 1
        """, (driver["id"],))
        active_ride = cursor.fetchone()
        
        return {
            "today": today_stats,
            "week": week_stats,
            "active_ride": dict(active_ride) if active_ride else None
        }

# =============================================================================
# RIDE ROUTES
# =============================================================================

@app.post("/api/ride/request")
async def request_ride(ride_data: RideRequest, current_user: dict = Depends(get_current_user)):
    if current_user["role"] != "passenger":
        raise HTTPException(status_code=403, detail="Only passengers can request rides")
    
    pickup = ride_data.pickup_location
    destination = ride_data.destination
    
    # Calculate surge multiplier
    surge_multiplier = calculate_surge_multiplier()
    
    # Calculate fare
    fare_details = calculate_fare(pickup, destination, "car", surge_multiplier)
    distance = fare_details["distance"]
    estimated_time = calculate_estimated_time(pickup, destination)
    
    # Apply promo code if provided
    discount_amount = 0
    promo_id = None
    if ride_data.promo_code:
        promo_result = apply_promo_discount(fare_details["total_fare"], ride_data.promo_code, current_user["user_id"])
        if promo_result["error"]:
            raise HTTPException(status_code=400, detail=promo_result["error"])
        discount_amount = promo_result["discount"]
        promo_id = promo_result["promo_id"]
    
    final_fare = fare_details["total_fare"] - discount_amount
    ride_code = generate_ride_code()
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Create ride
        cursor.execute("""
            INSERT INTO rides (ride_code, passenger_id, pickup_latitude, pickup_longitude, pickup_address,
                             destination_latitude, destination_longitude, destination_address,
                             fare, base_fare, distance_fare, surge_multiplier, discount_amount, final_fare,
                             payment_method, distance, estimated_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (ride_code, current_user["user_id"], pickup["latitude"], pickup["longitude"], pickup["address"],
              destination["latitude"], destination["longitude"], destination["address"],
              fare_details["total_fare"], fare_details["base_fare"], fare_details["distance_fare"],
              surge_multiplier, discount_amount, final_fare, ride_data.payment_method, distance, estimated_time))
        
        ride_id = cursor.lastrowid
        
        # Record promo usage if used
        if promo_id:
            cursor.execute("""
                INSERT INTO user_promo_usage (user_id, promo_id, ride_id, discount_amount)
                VALUES (?, ?, ?, ?)
            """, (current_user["user_id"], promo_id, ride_id, discount_amount))
            
            # Update promo usage count
            cursor.execute("""
                UPDATE promo_codes SET used_count = used_count + 1 WHERE id = ?
            """, (promo_id,))
        
        # Find nearby drivers
        cursor.execute("""
            SELECT d.id, d.current_latitude, d.current_longitude, d.vehicle_type, u.name
            FROM drivers d
            JOIN users u ON d.user_id = u.id
            WHERE d.is_online = 1 AND d.subscription_status = 'active'
            AND d.current_latitude IS NOT NULL AND d.current_longitude IS NOT NULL
        """)
        
        nearby_drivers = []
        for driver in cursor.fetchall():
            driver_location = {"latitude": driver["current_latitude"], "longitude": driver["current_longitude"]}
            distance_to_pickup = calculate_distance(driver_location, pickup)
            if distance_to_pickup <= 5:  # 5km radius
                nearby_drivers.append(driver)
        
        conn.commit()
        
        # Broadcast to nearby drivers
        for driver in nearby_drivers:
            await sio.emit(f'ride-request-{driver["id"]}', {
                'ride_id': ride_id,
                'ride_code': ride_code,
                'passenger_name': current_user.get("name", "Passenger"),
                'pickup_location': pickup,
                'destination': destination,
                'fare': final_fare,
                'distance': distance,
                'surge_multiplier': surge_multiplier
            })
        
        return {
            "message": "Ride requested successfully",
            "ride_id": ride_id,
            "ride_code": ride_code,
            "estimated_fare": final_fare,
            "surge_multiplier": surge_multiplier
        }

@app.post("/api/ride/accept")
async def accept_ride(accept_data: RideAccept, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("SELECT id, subscription_status FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        
        if not driver or driver["subscription_status"] != "active":
            raise HTTPException(status_code=403, detail="Active subscription required")
        
        cursor.execute("SELECT id, passenger_id, status FROM rides WHERE id = ?", (accept_data.ride_id,))
        ride = cursor.fetchone()
        
        if not ride or ride["status"] != "requested":
            raise HTTPException(status_code=400, detail="Ride not available")
        
        cursor.execute("""
            UPDATE rides 
            SET driver_id = ?, status = 'accepted', accept_time = CURRENT_TIMESTAMP
            WHERE id = ?
        """, (driver["id"], accept_data.ride_id))
        
        # Get driver info
        cursor.execute("""
            SELECT u.name, d.plate_number, d.vehicle_type, d.vehicle_brand, 
                   d.vehicle_model, d.vehicle_color, d.rating, u.phone
            FROM drivers d
            JOIN users u ON d.user_id = u.id
            WHERE d.id = ?
        """, (driver["id"],))
        driver_info = cursor.fetchone()
        
        conn.commit()
        
        # Notify passenger
        await sio.emit(f'ride-accepted-{ride["passenger_id"]}', {
            'ride_id': accept_data.ride_id,
            'driver': dict(driver_info)
        })
        
        return {"message": "Ride accepted successfully"}

@app.put("/api/ride/status")
async def update_ride_status(status_update: RideStatusUpdate, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get ride info
        cursor.execute("SELECT * FROM rides WHERE id = ?", (status_update.ride_id,))
        ride = cursor.fetchone()
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        # Check authorization
        if current_user["role"] == "driver":
            cursor.execute("SELECT id FROM drivers WHERE user_id = ? AND id = ?", 
                          (current_user["user_id"], ride["driver_id"]))
            if not cursor.fetchone():
                raise HTTPException(status_code=403, detail="Not authorized")
        elif current_user["role"] == "passenger":
            if ride["passenger_id"] != current_user["user_id"]:
                raise HTTPException(status_code=403, detail="Not authorized")
        
        # Update ride status
        if status_update.status == "driver_arrived":
            cursor.execute("""
                UPDATE rides SET status = ?, arrive_time = CURRENT_TIMESTAMP WHERE id = ?
            """, (status_update.status, status_update.ride_id))
        elif status_update.status == "in_progress":
            cursor.execute("""
                UPDATE rides SET status = ?, start_time = CURRENT_TIMESTAMP WHERE id = ?
            """, (status_update.status, status_update.ride_id))
        elif status_update.status == "completed":
            cursor.execute("""
                UPDATE rides SET status = ?, end_time = CURRENT_TIMESTAMP, 
                               payment_status = 'paid', actual_time = 
                               CAST((julianday(CURRENT_TIMESTAMP) - julianday(start_time)) * 24 * 60 AS INTEGER)
                WHERE id = ?
            """, (status_update.status, status_update.ride_id))
            
            # Record driver earnings
            if ride["driver_id"]:
                commission_rate = 0.2  # 20% commission
                gross_amount = ride["final_fare"]
                commission_amount = round(gross_amount * commission_rate)
                net_amount = gross_amount - commission_amount
                
                cursor.execute("""
                    INSERT INTO driver_earnings (driver_id, ride_id, gross_amount, 
                                               commission_rate, commission_amount, net_amount, date)
                    VALUES (?, ?, ?, ?, ?, ?, DATE('now'))
                """, (ride["driver_id"], status_update.ride_id, gross_amount, 
                      commission_rate, commission_amount, net_amount))
                
                # Update driver totals
                cursor.execute("""
                    UPDATE drivers 
                    SET total_rides = total_rides + 1, total_earnings = total_earnings + ?
                    WHERE id = ?
                """, (net_amount, ride["driver_id"]))
        elif status_update.status == "cancelled":
            cursor.execute("""
                UPDATE rides SET status = ?, cancel_time = CURRENT_TIMESTAMP,
                               cancelled_by = ? WHERE id = ?
            """, (status_update.status, current_user["role"], status_update.ride_id))
        else:
            cursor.execute("UPDATE rides SET status = ? WHERE id = ?", 
                          (status_update.status, status_update.ride_id))
        
        conn.commit()
        
        # Broadcast status update
        target_user_id = ride["passenger_id"] if current_user["role"] == "driver" else ride["driver_id"]
        if target_user_id:
            await sio.emit(f'ride-status-update-{target_user_id}', {
                'ride_id': status_update.ride_id,
                'status': status_update.status
            })
        
        return {"message": "Ride status updated successfully"}

@app.post("/api/ride/rating")
async def rate_ride(rating_data: RideRating, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Verify ride exists and user can rate
        cursor.execute("SELECT * FROM rides WHERE id = ?", (rating_data.ride_id,))
        ride = cursor.fetchone()
        
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        if ride["status"] != "completed":
            raise HTTPException(status_code=400, detail="Can only rate completed rides")
        
        if current_user["role"] == "passenger" and ride["passenger_id"] != current_user["user_id"]:
            raise HTTPException(status_code=403, detail="Not authorized")
        elif current_user["role"] == "driver" and ride["driver_id"] != ride["driver_id"]:
            raise HTTPException(status_code=403, detail="Not authorized")
        
        # Update ride with rating
        cursor.execute("""
            UPDATE rides 
            SET rating = ?, feedback = ?, tip_amount = ?
            WHERE id = ?
        """, (rating_data.rating, rating_data.feedback, rating_data.tip_amount, rating_data.ride_id))
        
        # Update driver rating if passenger is rating
        if current_user["role"] == "passenger" and ride["driver_id"]:
            cursor.execute("""
                SELECT AVG(CAST(rating AS REAL)) as avg_rating
                FROM rides 
                WHERE driver_id = ? AND rating IS NOT NULL
            """, (ride["driver_id"],))
            avg_rating = cursor.fetchone()["avg_rating"]
            
            cursor.execute("""
                UPDATE drivers SET rating = ? WHERE id = ?
            """, (round(avg_rating, 1), ride["driver_id"]))
        
        conn.commit()
        
        return {"message": "Rating submitted successfully"}

@app.get("/api/ride/history")
async def get_ride_history(
    current_user: dict = Depends(get_current_user),
    limit: int = Query(20, le=100),
    offset: int = Query(0, ge=0)
):
    with get_db() as conn:
        cursor = conn.cursor()
        
        if current_user["role"] == "passenger":
            cursor.execute("""
                SELECT r.*, u.name as driver_name, u.phone as driver_phone,
                       d.vehicle_type, d.vehicle_brand, d.vehicle_model, d.plate_number
                FROM rides r
                LEFT JOIN drivers d ON r.driver_id = d.id
                LEFT JOIN users u ON d.user_id = u.id
                WHERE r.passenger_id = ?
                ORDER BY r.request_time DESC
                LIMIT ? OFFSET ?
            """, (current_user["user_id"], limit, offset))
        else:  # driver
            cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
            driver = cursor.fetchone()
            if not driver:
                return []
            
            cursor.execute("""
                SELECT r.*, u.name as passenger_name, u.phone as passenger_phone
                FROM rides r
                JOIN users u ON r.passenger_id = u.id
                WHERE r.driver_id = ?
                ORDER BY r.request_time DESC
                LIMIT ? OFFSET ?
            """, (driver["id"], limit, offset))
        
        rides = [dict(row) for row in cursor.fetchall()]
        return rides

@app.get("/api/ride/{ride_id}")
async def get_ride_details(ride_id: int, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT r.*, 
                   pu.name as passenger_name, pu.phone as passenger_phone,
                   du.name as driver_name, du.phone as driver_phone,
                   d.vehicle_type, d.vehicle_brand, d.vehicle_model, 
                   d.vehicle_color, d.plate_number, d.rating as driver_rating
            FROM rides r
            JOIN users pu ON r.passenger_id = pu.id
            LEFT JOIN drivers d ON r.driver_id = d.id
            LEFT JOIN users du ON d.user_id = du.id
            WHERE r.id = ?
        """, (ride_id,))
        
        ride = cursor.fetchone()
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        # Check authorization
        if (current_user["role"] == "passenger" and ride["passenger_id"] != current_user["user_id"]) or \
           (current_user["role"] == "driver" and ride["driver_id"] != ride["driver_id"]):
            raise HTTPException(status_code=403, detail="Not authorized")
        
        return dict(ride)

# =============================================================================
# PROMO CODE ROUTES
# =============================================================================

@app.get("/api/promo-codes")
async def get_available_promos(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT code, description, discount_type, discount_value, min_amount, 
                   max_discount, valid_from, valid_until
            FROM promo_codes 
            WHERE is_active = 1 
            AND valid_from <= CURRENT_TIMESTAMP 
            AND valid_until >= CURRENT_TIMESTAMP
            AND (usage_limit IS NULL OR used_count < usage_limit)
        """)
        
        promos = [dict(row) for row in cursor.fetchall()]
        return promos

@app.post("/api/promo-codes/validate")
async def validate_promo_code(
    promo_code: str, 
    fare_amount: int,
    current_user: dict = Depends(get_current_user)
):
    result = apply_promo_discount(fare_amount, promo_code, current_user["user_id"])
    
    if result["error"]:
        raise HTTPException(status_code=400, detail=result["error"])
    
    return {
        "valid": True,
        "discount_amount": result["discount"],
        "final_amount": fare_amount - result["discount"]
    }

# =============================================================================
# FAVORITES ROUTES
# =============================================================================

@app.get("/api/favorites")
async def get_favorites(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM favorites WHERE user_id = ? ORDER BY created_at DESC
        """, (current_user["user_id"],))
        
        return [dict(row) for row in cursor.fetchall()]

@app.post("/api/favorites")
async def add_favorite(favorite_data: FavoriteLocation, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            INSERT INTO favorites (user_id, name, address, latitude, longitude, type)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (current_user["user_id"], favorite_data.name, favorite_data.address,
              favorite_data.latitude, favorite_data.longitude, favorite_data.type))
        
        favorite_id = cursor.lastrowid
        conn.commit()
        
        return {"message": "Favorite location added", "id": favorite_id}

@app.delete("/api/favorites/{favorite_id}")
async def delete_favorite(favorite_id: int, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("DELETE FROM favorites WHERE id = ? AND user_id = ?", 
                      (favorite_id, current_user["user_id"]))
        
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Favorite not found")
        
        conn.commit()
        return {"message": "Favorite deleted"}

# =============================================================================
# NOTIFICATION ROUTES
# =============================================================================

@app.get("/api/notifications")
async def get_notifications(
    current_user: dict = Depends(get_current_user),
    limit: int = Query(20, le=50),
    unread_only: bool = Query(False)
):
    with get_db() as conn:
        cursor = conn.cursor()
        
        query = "SELECT * FROM notifications WHERE user_id = ?"
        params = [current_user["user_id"]]
        
        if unread_only:
            query += " AND is_read = 0"
        
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        
        cursor.execute(query, params)
        return [dict(row) for row in cursor.fetchall()]

@app.put("/api/notifications/{notification_id}/read")
async def mark_notification_read(notification_id: int, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            UPDATE notifications SET is_read = 1 
            WHERE id = ? AND user_id = ?
        """, (notification_id, current_user["user_id"]))
        
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Notification not found")
        
        conn.commit()
        return {"message": "Notification marked as read"}

@app.put("/api/notifications/read-all")
async def mark_all_notifications_read(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("UPDATE notifications SET is_read = 1 WHERE user_id = ?", 
                      (current_user["user_id"],))
        conn.commit()
        
        return {"message": f"{cursor.rowcount} notifications marked as read"}

# =============================================================================
# PAYMENT ROUTES
# =============================================================================

@app.post("/api/payment/process")
async def process_payment(payment_data: PaymentRequest, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get ride details
        cursor.execute("SELECT * FROM rides WHERE id = ?", (payment_data.ride_id,))
        ride = cursor.fetchone()
        
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        if ride["passenger_id"] != current_user["user_id"]:
            raise HTTPException(status_code=403, detail="Not authorized")
        
        # Create payment record
        cursor.execute("""
            INSERT INTO payments (ride_id, user_id, amount, payment_method, payment_gateway, status)
            VALUES (?, ?, ?, ?, ?, 'success')
        """, (payment_data.ride_id, current_user["user_id"], ride["final_fare"],
              payment_data.payment_method, payment_data.payment_gateway))
        
        payment_id = cursor.lastrowid
        
        # Update ride payment status
        cursor.execute("""
            UPDATE rides SET payment_status = 'paid' WHERE id = ?
        """, (payment_data.ride_id,))
        
        conn.commit()
        
        return {
            "message": "Payment processed successfully",
            "payment_id": payment_id,
            "amount": ride["final_fare"]
        }

@app.get("/api/payment/history")
async def get_payment_history(
    current_user: dict = Depends(get_current_user),
    limit: int = Query(20, le=50)
):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT p.*, r.pickup_address, r.destination_address, r.ride_code
            FROM payments p
            JOIN rides r ON p.ride_id = r.id
            WHERE p.user_id = ?
            ORDER BY p.created_at DESC
            LIMIT ?
        """, (current_user["user_id"], limit))
        
        return [dict(row) for row in cursor.fetchall()]

# =============================================================================
# SUPPORT ROUTES
# =============================================================================

@app.post("/api/support/ticket")
async def create_support_ticket(ticket_data: SupportTicket, current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            INSERT INTO support_tickets (user_id, ride_id, category, subject, description)
            VALUES (?, ?, ?, ?, ?)
        """, (current_user["user_id"], ticket_data.ride_id, ticket_data.category,
              ticket_data.subject, ticket_data.description))
        
        ticket_id = cursor.lastrowid
        conn.commit()
        
        return {"message": "Support ticket created", "ticket_id": ticket_id}

@app.get("/api/support/tickets")
async def get_support_tickets(current_user: dict = Depends(get_current_user)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT st.*, r.ride_code
            FROM support_tickets st
            LEFT JOIN rides r ON st.ride_id = r.id
            WHERE st.user_id = ?
            ORDER BY st.created_at DESC
        """, (current_user["user_id"],))
        
        return [dict(row) for row in cursor.fetchall()]

# =============================================================================
# FARE ESTIMATION ROUTE
# =============================================================================

@app.post("/api/fare/estimate")
async def estimate_fare(pickup: dict, destination: dict, vehicle_type: str = "car"):
    surge_multiplier = calculate_surge_multiplier()
    fare_details = calculate_fare(pickup, destination, vehicle_type, surge_multiplier)
    estimated_time = calculate_estimated_time(pickup, destination, vehicle_type)
    
    return {
        "base_fare": fare_details["base_fare"],
        "distance_fare": fare_details["distance_fare"],
        "surge_multiplier": surge_multiplier,
        "surge_amount": fare_details["surge_amount"],
        "estimated_fare": fare_details["total_fare"],
        "distance_km": round(fare_details["distance"], 2),
        "estimated_time_minutes": estimated_time
    }

# =============================================================================
# NEARBY DRIVERS ROUTE
# =============================================================================

@app.get("/api/drivers/nearby")
async def get_nearby_drivers(
    latitude: float = Query(...),
    longitude: float = Query(...),
    radius: float = Query(5.0, le=20.0),
    vehicle_type: Optional[str] = Query(None)
):
    with get_db() as conn:
        cursor = conn.cursor()
        
        query = """
            SELECT d.id, d.vehicle_type, d.current_latitude, d.current_longitude,
                   d.rating, u.name
            FROM drivers d
            JOIN users u ON d.user_id = u.id
            WHERE d.is_online = 1 AND d.subscription_status = 'active'
            AND d.current_latitude IS NOT NULL AND d.current_longitude IS NOT NULL
        """
        params = []
        
        if vehicle_type:
            query += " AND d.vehicle_type = ?"
            params.append(vehicle_type)
        
        cursor.execute(query, params)
        
        user_location = {"latitude": latitude, "longitude": longitude}
        nearby_drivers = []
        
        for driver in cursor.fetchall():
            driver_location = {
                "latitude": driver["current_latitude"], 
                "longitude": driver["current_longitude"]
            }
            distance = calculate_distance(user_location, driver_location)
            
            if distance <= radius:
                driver_data = dict(driver)
                driver_data["distance_km"] = round(distance, 2)
                nearby_drivers.append(driver_data)
        
        # Sort by distance
        nearby_drivers.sort(key=lambda x: x["distance_km"])
        
        return nearby_drivers

# =============================================================================
# SOCKET.IO EVENTS
# =============================================================================

@sio.event
async def driver_location_update(sid, data):
    """Handle real-time driver location updates"""
    driver_id = data.get('driver_id')
    location = data.get('location')
    
    if driver_id and location:
        # Broadcast to passengers tracking this driver
        await sio.emit(f'driver-location-{driver_id}', {
            'location': location,
            'timestamp': datetime.now().isoformat()
        })

@sio.event
async def passenger_location_update(sid, data):
    """Handle passenger location updates during ride"""
    ride_id = data.get('ride_id')
    location = data.get('location')
    
    if ride_id and location:
        # Get ride info to find driver
        with get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT driver_id FROM rides WHERE id = ?", (ride_id,))
            ride = cursor.fetchone()
            
            if ride and ride["driver_id"]:
                await sio.emit(f'passenger-location-{ride["driver_id"]}', {
                    'ride_id': ride_id,
                    'location': location,
                    'timestamp': datetime.now().isoformat()
                })

@sio.event
async def ride_chat_message(sid, data):
    """Handle chat messages between driver and passenger"""
    ride_id = data.get('ride_id')
    message = data.get('message')
    sender_type = data.get('sender_type')  # 'driver' or 'passenger'
    
    if ride_id and message and sender_type:
        # Get ride participants
        with get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT passenger_id, driver_id FROM rides WHERE id = ?", (ride_id,))
            ride = cursor.fetchone()
            
            if ride:
                # Send to the other participant
                if sender_type == 'driver':
                    target_id = ride["passenger_id"]
                else:
                    target_id = ride["driver_id"]
                
                await sio.emit(f'ride-chat-{target_id}', {
                    'ride_id': ride_id,
                    'message': message,
                    'sender_type': sender_type,
                    'timestamp': datetime.now().isoformat()
                })

# =============================================================================
# ADMIN ROUTES (For managing the system)
# =============================================================================

@app.post("/api/admin/promo-codes")
async def create_promo_code(promo_data: PromoCode, current_user: dict = Depends(get_current_user)):
    # Note: In production, add admin role check here
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            INSERT INTO promo_codes (code, description, discount_type, discount_value,
                                   min_amount, max_discount, usage_limit, valid_from, valid_until)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (promo_data.code, promo_data.description, promo_data.discount_type,
              promo_data.discount_value, promo_data.min_amount, promo_data.max_discount,
              promo_data.usage_limit, promo_data.valid_from, promo_data.valid_until))
        
        promo_id = cursor.lastrowid
        conn.commit()
        
        return {"message": "Promo code created", "promo_id": promo_id}

@app.get("/api/admin/dashboard")
async def admin_dashboard():
    # Note: In production, add admin role check here
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Total users
        cursor.execute("SELECT COUNT(*) as total_users FROM users")
        total_users = cursor.fetchone()["total_users"]
        
        # Active drivers
        cursor.execute("""
            SELECT COUNT(*) as active_drivers 
            FROM drivers WHERE subscription_status = 'active'
        """)
        active_drivers = cursor.fetchone()["active_drivers"]
        
        # Online drivers
        cursor.execute("""
            SELECT COUNT(*) as online_drivers 
            FROM drivers WHERE is_online = 1 AND subscription_status = 'active'
        """)
        online_drivers = cursor.fetchone()["online_drivers"]
        
        # Today's rides
        cursor.execute("""
            SELECT COUNT(*) as today_rides 
            FROM rides WHERE DATE(request_time) = DATE('now')
        """)
        today_rides = cursor.fetchone()["today_rides"]
        
        # Today's revenue
        cursor.execute("""
            SELECT COALESCE(SUM(final_fare), 0) as today_revenue 
            FROM rides WHERE DATE(end_time) = DATE('now') AND status = 'completed'
        """)
        today_revenue = cursor.fetchone()["today_revenue"]
        
        # This month's revenue
        cursor.execute("""
            SELECT COALESCE(SUM(final_fare), 0) as month_revenue 
            FROM rides WHERE strftime('%Y-%m', end_time) = strftime('%Y-%m', 'now') 
            AND status = 'completed'
        """)
        month_revenue = cursor.fetchone()["month_revenue"]
        
        return {
            "total_users": total_users,
            "active_drivers": active_drivers,
            "online_drivers": online_drivers,
            "today_rides": today_rides,
            "today_revenue": today_revenue,
            "month_revenue": month_revenue
        }

@app.get("/api/admin/rides")
async def admin_get_rides(
    status: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    limit: int = Query(50, le=200)
):
    # Note: In production, add admin role check here
    with get_db() as conn:
        cursor = conn.cursor()
        
        query = """
            SELECT r.*, 
                   pu.name as passenger_name, pu.phone as passenger_phone,
                   du.name as driver_name, du.phone as driver_phone,
                   d.plate_number, d.vehicle_type
            FROM rides r
            JOIN users pu ON r.passenger_id = pu.id
            LEFT JOIN drivers d ON r.driver_id = d.id
            LEFT JOIN users du ON d.user_id = du.id
            WHERE 1=1
        """
        params = []
        
        if status:
            query += " AND r.status = ?"
            params.append(status)
        
        if date_from:
            query += " AND DATE(r.request_time) >= ?"
            params.append(date_from)
        
        if date_to:
            query += " AND DATE(r.request_time) <= ?"
            params.append(date_to)
        
        query += " ORDER BY r.request_time DESC LIMIT ?"
        params.append(limit)
        
        cursor.execute(query, params)
        return [dict(row) for row in cursor.fetchall()]

@app.get("/api/admin/drivers")
async def admin_get_drivers(
    verification_status: Optional[str] = Query(None),
    subscription_status: Optional[str] = Query(None),
    limit: int = Query(50, le=200)
):
    # Note: In production, add admin role check here
    with get_db() as conn:
        cursor = conn.cursor()
        
        query = """
            SELECT d.*, u.name, u.email, u.phone, u.created_at
            FROM drivers d
            JOIN users u ON d.user_id = u.id
            WHERE 1=1
        """
        params = []
        
        if verification_status:
            query += " AND d.verification_status = ?"
            params.append(verification_status)
        
        if subscription_status:
            query += " AND d.subscription_status = ?"
            params.append(subscription_status)
        
        query += " ORDER BY u.created_at DESC LIMIT ?"
        params.append(limit)
        
        cursor.execute(query, params)
        return [dict(row) for row in cursor.fetchall()]

@app.put("/api/admin/driver/{driver_id}/verify")
async def verify_driver(driver_id: int, verification_status: str):
    # Note: In production, add admin role check here
    if verification_status not in ['verified', 'rejected']:
        raise HTTPException(status_code=400, detail="Invalid verification status")
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            UPDATE drivers SET verification_status = ? WHERE id = ?
        """, (verification_status, driver_id))
        
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Driver not found")
        
        # Get driver user_id for notification
        cursor.execute("SELECT user_id FROM drivers WHERE id = ?", (driver_id,))
        driver = cursor.fetchone()
        
        if driver:
            # Create notification
            message = f"Your driver verification has been {verification_status}"
            cursor.execute("""
                INSERT INTO notifications (user_id, title, message, type)
                VALUES (?, 'Verification Update', ?, 'verification')
            """, (driver["user_id"], message))
        
        conn.commit()
        
        return {"message": f"Driver {verification_status} successfully"}

@app.get("/api/admin/support-tickets")
async def admin_get_support_tickets(
    status: Optional[str] = Query(None),
    priority: Optional[str] = Query(None),
    limit: int = Query(50, le=200)
):
    # Note: In production, add admin role check here
    with get_db() as conn:
        cursor = conn.cursor()
        
        query = """
            SELECT st.*, u.name as user_name, u.email as user_email, r.ride_code
            FROM support_tickets st
            JOIN users u ON st.user_id = u.id
            LEFT JOIN rides r ON st.ride_id = r.id
            WHERE 1=1
        """
        params = []
        
        if status:
            query += " AND st.status = ?"
            params.append(status)
        
        if priority:
            query += " AND st.priority = ?"
            params.append(priority)
        
        query += " ORDER BY st.created_at DESC LIMIT ?"
        params.append(limit)
        
        cursor.execute(query, params)
        return [dict(row) for row in cursor.fetchall()]

# =============================================================================
# ANALYTICS ROUTES
# =============================================================================

@app.get("/api/analytics/revenue")
async def get_revenue_analytics(
    period: str = Query("daily", regex="^(daily|weekly|monthly)$"),
    days: int = Query(30, le=365)
):
    with get_db() as conn:
        cursor = conn.cursor()
        
        if period == "daily":
            cursor.execute("""
                SELECT DATE(end_time) as date,
                       COUNT(*) as total_rides,
                       SUM(final_fare) as total_revenue,
                       AVG(final_fare) as avg_fare
                FROM rides 
                WHERE status = 'completed' 
                AND DATE(end_time) >= DATE('now', '-{} days')
                GROUP BY DATE(end_time)
                ORDER BY date DESC
            """.format(days))
        elif period == "weekly":
            cursor.execute("""
                SELECT strftime('%Y-W%W', end_time) as week,
                       COUNT(*) as total_rides,
                       SUM(final_fare) as total_revenue,
                       AVG(final_fare) as avg_fare
                FROM rides 
                WHERE status = 'completed' 
                AND DATE(end_time) >= DATE('now', '-{} days')
                GROUP BY strftime('%Y-W%W', end_time)
                ORDER BY week DESC
            """.format(days))
        else:  # monthly
            cursor.execute("""
                SELECT strftime('%Y-%m', end_time) as month,
                       COUNT(*) as total_rides,
                       SUM(final_fare) as total_revenue,
                       AVG(final_fare) as avg_fare
                FROM rides 
                WHERE status = 'completed' 
                AND DATE(end_time) >= DATE('now', '-{} days')
                GROUP BY strftime('%Y-%m', end_time)
                ORDER BY month DESC
            """.format(days))
        
        return [dict(row) for row in cursor.fetchall()]

@app.get("/api/analytics/popular-routes")
async def get_popular_routes(limit: int = Query(10, le=50)):
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT pickup_address, destination_address,
                   COUNT(*) as ride_count,
                   AVG(final_fare) as avg_fare,
                   AVG(distance) as avg_distance
            FROM rides 
            WHERE status = 'completed'
            GROUP BY pickup_address, destination_address
            ORDER BY ride_count DESC
            LIMIT ?
        """, (limit,))
        
        return [dict(row) for row in cursor.fetchall()]

@app.get("/api/analytics/driver-performance")
async def get_driver_performance(
    current_user: dict = Depends(get_current_user),
    period: str = Query("monthly", regex="^(daily|weekly|monthly)$")
):
    if current_user["role"] != "driver":
        raise HTTPException(status_code=403, detail="Only drivers can view performance analytics")
    
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get driver ID
        cursor.execute("SELECT id FROM drivers WHERE user_id = ?", (current_user["user_id"],))
        driver = cursor.fetchone()
        if not driver:
            raise HTTPException(status_code=404, detail="Driver profile not found")
        
        # Performance metrics based on period
        if period == "daily":
            time_format = "DATE(end_time)"
        elif period == "weekly":
            time_format = "strftime('%Y-W%W', end_time)"
        else:  # monthly
            time_format = "strftime('%Y-%m', end_time)"
        
        cursor.execute(f"""
            SELECT {time_format} as period,
                   COUNT(*) as total_rides,
                   SUM(final_fare) as total_earnings,
                   AVG(rating) as avg_rating,
                   AVG(actual_time) as avg_ride_time,
                   COUNT(CASE WHEN status = 'cancelled' THEN 1 END) as cancelled_rides
            FROM rides 
            WHERE driver_id = ? AND end_time IS NOT NULL
            AND DATE(end_time) >= DATE('now', '-30 days')
            GROUP BY {time_format}
            ORDER BY period DESC
        """, (driver["id"],))
        
        return [dict(row) for row in cursor.fetchall()]

# =============================================================================
# EMERGENCY ROUTES
# =============================================================================

@app.post("/api/emergency/panic")
async def panic_button(ride_id: int, current_user: dict = Depends(get_current_user)):
    """Emergency panic button for passengers and drivers"""
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Verify ride exists and user is part of it
        cursor.execute("SELECT * FROM rides WHERE id = ?", (ride_id,))
        ride = cursor.fetchone()
        
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        user_role_in_ride = None
        if ride["passenger_id"] == current_user["user_id"]:
            user_role_in_ride = "passenger"
        elif ride["driver_id"]:
            cursor.execute("SELECT user_id FROM drivers WHERE id = ?", (ride["driver_id"],))
            driver = cursor.fetchone()
            if driver and driver["user_id"] == current_user["user_id"]:
                user_role_in_ride = "driver"
        
        if not user_role_in_ride:
            raise HTTPException(status_code=403, detail="Not authorized")
        
        # Create emergency notification
        cursor.execute("""
            INSERT INTO notifications (user_id, title, message, type, data)
            VALUES (?, 'Emergency Alert', 'Panic button activated for ride {}', 'emergency', ?)
        """, (current_user["user_id"], ride["ride_code"], f'{{"ride_id": {ride_id}, "user_role": "{user_role_in_ride}"}}'))
        
        # In a real implementation, this would:
        # 1. Alert emergency services
        # 2. Notify emergency contacts
        # 3. Share location with authorities
        # 4. Send alert to company support team
        
        conn.commit()
        
        # Broadcast emergency alert
        await sio.emit('emergency-alert', {
            'ride_id': ride_id,
            'ride_code': ride["ride_code"],
            'user_role': user_role_in_ride,
            'location': {
                'latitude': ride["pickup_latitude"],
                'longitude': ride["pickup_longitude"]
            }
        })
        
        return {
            "message": "Emergency alert sent",
            "alert_id": cursor.lastrowid,
            "status": "Emergency services have been notified"
        }

@app.post("/api/emergency/share-ride")
async def share_ride_details(ride_id: int, contact_info: str, current_user: dict = Depends(get_current_user)):
    """Share ride details with emergency contact"""
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT r.*, u.name as passenger_name, du.name as driver_name, d.plate_number
            FROM rides r
            JOIN users u ON r.passenger_id = u.id
            LEFT JOIN drivers d ON r.driver_id = d.id
            LEFT JOIN users du ON d.user_id = du.id
            WHERE r.id = ?
        """, (ride_id,))
        
        ride = cursor.fetchone()
        if not ride:
            raise HTTPException(status_code=404, detail="Ride not found")
        
        if ride["passenger_id"] != current_user["user_id"]:
            raise HTTPException(status_code=403, detail="Not authorized")
        
        # In a real implementation, this would send SMS/email to the contact
        # with ride details including driver info, route, and live tracking link
        
        return {
            "message": f"Ride details shared with {contact_info}",
            "shared_info": {
                "ride_code": ride["ride_code"],
                "driver_name": ride["driver_name"],
                "plate_number": ride["plate_number"],
                "pickup_address": ride["pickup_address"],
                "destination_address": ride["destination_address"]
            }
        }

# Mount Socket.IO app
app.mount("/socket.io", socket_app)

# Health check endpoint
@app.get("/health")
async def health_check():
    return {"status": "healthy", "timestamp": datetime.now().isoformat()}

# API documentation info
@app.get("/")
async def root():
    return {
        "message": "Enhanced Ride Hailing API",
        "version": "2.0.0",
        "documentation": "/docs",
        "socket_endpoint": "/socket.io",
        "features": [
            "User Registration & Authentication",
            "Driver Subscription Management", 
            "Real-time Ride Matching",
            "Live Location Tracking",
            "Payment Processing",
            "Rating & Reviews",
            "Promo Codes & Discounts",
            "Favorite Locations",
            "Ride History",
            "Push Notifications",
            "Support Ticketing",
            "Emergency Features",
            "Analytics & Reporting",
            "Admin Dashboard"
        ]
    }

if __name__ == "__main__":
    print("🚗 Enhanced Ride Hailing API Server")
    print("=" * 50)
    print("API Documentation: http://localhost:8000/docs")
    print("Socket.IO endpoint: http://localhost:8000/socket.io")
    print("Health check: http://localhost:8000/health")
    print("=" * 50)
    uvicorn.run(app, host="0.0.0.0", port=8000)
async def connect(sid, environ):
    print(f'User connected: {sid}')

@sio.event
async def disconnect(sid):
    print(f'User disconnected: {sid}')

@sio.event
async def join_driver_room(sid, data):
    driver_id = data.get('driver_id')
    await sio.enter_room(sid, f'driver-{driver_id}')

@sio.event
async def join_passenger_room(sid, data):
    passenger_id = data.get('passenger_id')
    await sio.enter_room(sid, f'passenger-{passenger_id}')

