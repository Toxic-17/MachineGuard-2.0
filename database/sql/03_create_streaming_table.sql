USE machineguard20;

CREATE TABLE IF NOT EXISTS machine_sensor_events (
    event_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    machine_id INT NOT NULL,
    machine_type VARCHAR(10) NOT NULL,
    air_temperature DOUBLE,
    process_temperature DOUBLE,
    rotational_speed INT,
    torque DOUBLE,
    tool_wear INT,
    event_timestamp DATETIME(6) NOT NULL,
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_machine_id (machine_id),
    INDEX idx_event_timestamp (event_timestamp)
);