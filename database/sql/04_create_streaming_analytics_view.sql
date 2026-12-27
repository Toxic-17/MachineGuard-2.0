USE machineguard20;

CREATE OR REPLACE VIEW streaming_machine_summary AS
SELECT
    machine_type,
    COUNT(*) AS total_events,
    COUNT(DISTINCT machine_id) AS unique_machines,
    ROUND(AVG(air_temperature), 2) AS avg_air_temperature,
    ROUND(AVG(process_temperature), 2) AS avg_process_temperature,
    ROUND(AVG(rotational_speed), 2) AS avg_rotational_speed,
    ROUND(AVG(torque), 2) AS avg_torque,
    ROUND(AVG(tool_wear), 2) AS avg_tool_wear,
    MAX(event_timestamp) AS latest_event
FROM machine_sensor_events
GROUP BY machine_type;