{# AIS ship type code -> simple group #}
{% macro ship_type_group(code) -%}
    case
        when {{ code }} = 30 then 'fishing'
        when {{ code }} in (31, 32, 52) then 'tug'
        when {{ code }} = 35 then 'military'
        when {{ code }} in (36, 37) then 'leisure'
        when {{ code }} between 40 and 49 then 'high speed'
        when {{ code }} between 50 and 59 then 'service'
        when {{ code }} between 60 and 69 then 'passenger'
        when {{ code }} between 70 and 79 then 'cargo'
        when {{ code }} between 80 and 89 then 'tanker'
        when {{ code }} is null then 'unknown'
        else 'other'
    end
{%- endmacro %}
