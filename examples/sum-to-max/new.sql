CREATE TABLE readings (
  device_id STRING,
  kwh BIGINT
) WITH (
  'connector' = 'datagen'
);

CREATE TABLE device_energy (
  device_id STRING,
  kwh BIGINT,
  PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
  'connector' = 'blackhole'
);

INSERT INTO device_energy
SELECT device_id, MAX(kwh) AS kwh
FROM readings
GROUP BY device_id;
