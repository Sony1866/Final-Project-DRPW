{#- Filter shared by every mart: merchandise lines that are not extreme outliers. -#}
{% macro analysable() -%}
    product_type = '{{ var("analysable_product_type") }}' AND NOT is_outlier
{%- endmacro %}
