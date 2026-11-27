{# same three boxes as BALTIC_BOXES in config.py #}
{% macro in_baltic(lat, lon) -%}
    (({{ lat }} between 54.0 and 58.0 and {{ lon }} between 9.5 and 13.0)
    or ({{ lat }} between 53.5 and 60.8 and {{ lon }} between 12.0 and 30.5)
    or ({{ lat }} between 60.0 and 66.0 and {{ lon }} between 16.5 and 26.0))
{%- endmacro %}

{# places where vessels leave our area (Skagerrak, Kiel Canal, St Petersburg), going silent there is normal #}
{% macro in_exit_zone(lat, lon) -%}
    (({{ lat }} > 57.3 and {{ lon }} < 11.2)
    or ({{ lat }} < 54.6 and {{ lon }} < 10.3)
    or ({{ lat }} > 59.6 and {{ lon }} > 29.5))
{%- endmacro %}
