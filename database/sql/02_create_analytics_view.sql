USE machineguard20;

CREATE OR REPLACE VIEW machine_failure_summary AS
SELECT
    machine_type,
    COUNT(*) AS total_machines,
    SUM(machine_failure) AS total_failures,
    COUNT(*) - SUM(machine_failure) AS healthy_machines,
    ROUND(AVG(machine_failure) * 100, 2) AS failure_rate_percent,
    ROUND(AVG(air_temperature), 2) AS avg_air_temperature,
    ROUND(AVG(process_temperature), 2) AS avg_process_temperature,
    ROUND(AVG(rotational_speed), 2) AS avg_rotational_speed,
    ROUND(AVG(torque), 2) AS avg_torque
FROM machines
GROUP BY machine_type;