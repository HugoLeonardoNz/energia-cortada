select dia, fonte from {{ ref('mart_dia') }} group by all having count(*) > 1
