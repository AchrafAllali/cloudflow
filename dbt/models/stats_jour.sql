SELECT (date_utc AT TIME ZONE 'UTC')::date AS jour,
       count(*) AS nombre,
       max(magnitude) AS magnitude_max,
       round(avg(magnitude), 2) AS magnitude_moyenne
FROM {{ source('silver', 'seismes') }}
GROUP BY 1
