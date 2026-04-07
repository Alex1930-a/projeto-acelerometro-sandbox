-- Estrutura alinhada com docker/api/app/models.py (tabela Reading)
-- Uma linha por leitura: MAC, acelerômetro, timestamp do dispositivo, created_at no servidor, GPS opcional

CREATE TABLE IF NOT EXISTS readings (
    id SERIAL PRIMARY KEY,
    mac_address VARCHAR(17) NOT NULL,
    device_name VARCHAR(100),
    timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    accel_x DOUBLE PRECISION NOT NULL,
    accel_y DOUBLE PRECISION NOT NULL,
    accel_z DOUBLE PRECISION NOT NULL,
    accel_module DOUBLE PRECISION NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    gps_speed DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_readings_mac ON readings(mac_address);
CREATE INDEX IF NOT EXISTS idx_readings_timestamp ON readings(timestamp);
CREATE INDEX IF NOT EXISTS idx_readings_created_at ON readings(created_at);
CREATE INDEX IF NOT EXISTS idx_readings_mac_created ON readings(mac_address, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_readings_gps ON readings(latitude, longitude) WHERE latitude IS NOT NULL AND longitude IS NOT NULL;
