USE machineguard20;

CREATE TABLE IF NOT EXISTS machines (
    machine_id INT AUTO_INCREMENT PRIMARY KEY,
    machine_type VARCHAR(10) NOT NULL,
    air_temperature DOUBLE,
    process_temperature DOUBLE,
    rotational_speed INT,
    torque DOUBLE,
    tool_wear INT,
    machine_failure TINYINT(1) DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
