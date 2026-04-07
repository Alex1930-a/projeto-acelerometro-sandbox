"""Modelos SQLAlchemy - Estrutura Unificada"""
from sqlalchemy import Column, Integer, String, Float, DateTime
from sqlalchemy.sql import func
from .database import Base


class Reading(Base):
    __tablename__ = "readings"

    id = Column(Integer, primary_key=True, index=True)
    
    # Dados do dispositivo (agora diretamente na tabela)
    mac_address = Column(String(17), nullable=False, index=True)
    device_name = Column(String(100), nullable=True)
    
    # Data e hora
    timestamp = Column(DateTime(timezone=True), nullable=False, index=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    
    # Eixos (X, Y, Z)
    accel_x = Column(Float, nullable=False)
    accel_y = Column(Float, nullable=False)
    accel_z = Column(Float, nullable=False)
    accel_module = Column(Float, nullable=False)
    
    # GPS (latitude e longitude - opcional)
    latitude = Column(Float, nullable=True, index=True)
    longitude = Column(Float, nullable=True, index=True)
    # Velocidade reportada pelo GPS do dispositivo (m/s; Android Location.getSpeed)
    gps_speed = Column(Float, nullable=True)
