"""Schemas Pydantic para validacao de dados"""
from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, List, Union


class DeviceBase(BaseModel):
    mac_address: str = Field(..., max_length=17)
    device_name: Optional[str] = None


class DeviceCreate(DeviceBase):
    pass


class DeviceResponse(DeviceBase):
    id: int
    created_at: datetime

    class Config:
        from_attributes = True


class AxisReadingBase(BaseModel):
    accel_x: float
    accel_y: float
    accel_z: float
    accel_module: float


class GPSReadingBase(BaseModel):
    latitude: float
    longitude: float


class ReadingBase(BaseModel):
    timestamp: datetime


class ReadingCreate(ReadingBase):
    device_id: int
    axis: AxisReadingBase
    gps: Optional[GPSReadingBase] = None


class ReadingResponse(ReadingBase):
    id: int
    device_id: int
    created_at: datetime
    axis: AxisReadingBase
    gps: Optional[GPSReadingBase] = None

    class Config:
        from_attributes = True


# Schema para receber dados brutos do tablet (formato app Android / MQTT)
class TabletDataPoint(BaseModel):
    x: Optional[float] = Field(None, alias="Accel_X")
    y: Optional[float] = Field(None, alias="Accel_Y")
    z: Optional[float] = Field(None, alias="Accel_Z")
    lat: Optional[float] = Field(None, alias="GPS_Latitude")
    lon: Optional[float] = Field(None, alias="GPS_Longitude")
    ts: Optional[Union[str, int, float]] = Field(None, alias="timestamp")  # ISO string ou ms epoch
    # Velocidade GPS em m/s (ex.: Location.getSpeed no Android)
    speed: Optional[float] = Field(None, alias="GPS_Speed")
    gps_speed: Optional[float] = None
    # Campo explícito m/s enviado pelo app BeaconX (prioridade na gravação)
    gps_speed_ms: Optional[float] = Field(None, alias="GPS_Speed_m_s")

    class Config:
        populate_by_name = True


class TabletDataRequest(BaseModel):
    device_name: Optional[str] = None
    device_address: Optional[str] = None
    accel_data: Optional[List[TabletDataPoint]] = None
    Accel_X: Optional[float] = None
    Accel_Y: Optional[float] = None
    Accel_Z: Optional[float] = None
    GPS_Latitude: Optional[float] = None
    GPS_Longitude: Optional[float] = None
    GPS_Speed: Optional[float] = None  # m/s (legado)
    GPS_Speed_m_s: Optional[float] = None  # m/s (nome preferido do app)
    timestamp: Optional[str] = None


class DeviceEventRequest(BaseModel):
    event: str  # "device_connected" ou "device_disconnected"
    device_name: Optional[str] = None
    device_address: Optional[str] = None
