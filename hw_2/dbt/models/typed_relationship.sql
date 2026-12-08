-- GLEIF publishes timestamps with an explicit UTC offset. Invalid values
-- become NULL so the batch quality gate can report them together.
select
    batch_id,
    row_no,
    nullif(upper(trim(russian_lei)), '')          as russian_lei,
    nullif(trim(russian_name), '')                as russian_name,
    nullif(upper(trim(foreign_lei)), '')          as foreign_lei,
    nullif(trim(foreign_name), '')                as foreign_name,
    nullif(upper(trim(foreign_jurisdiction)), '') as foreign_jurisdiction,
    nullif(upper(trim(relationship_type)), '')    as relationship_type,
    nullif(upper(trim(relationship_status)), '')  as relationship_status,
    nullif(upper(trim(registration_status)), '')  as registration_status,
    nullif(trim(evidence_url), '')                as evidence_url,
    case when trim(last_update_text) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?([Zz]|[+-][0-9]{2}:?[0-9]{2})$'
              and pg_input_is_valid(trim(last_update_text), 'timestamp with time zone')
         then trim(last_update_text)::timestamptz
    end                                          as last_update,
    nullif(upper(trim(corroboration_level)), '')  as corroboration_level
from {{ ref('relationship_fields') }}
