-- Every edge of every EPA AQI band, through the macro the mart uses. Returns the wrong ones;
-- the test passes when there are none. Needs no data, so CI runs it too.
select aqi, expected, {{ aqi_category('aqi') }} as actual
from (values
    (0, 'good'), (50, 'good'), (51, 'moderate'), (100, 'moderate'),
    (101, 'unhealthy_sensitive'), (150, 'unhealthy_sensitive'),
    (151, 'unhealthy'), (200, 'unhealthy'),
    (201, 'very_unhealthy'), (300, 'very_unhealthy'),
    (301, 'hazardous'), (500, 'hazardous')
) as t(aqi, expected)
where {{ aqi_category('aqi') }} is distinct from expected
