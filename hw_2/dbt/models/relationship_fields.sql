-- Leave the raw object intact and expose each input field by name.
select
    batch_id,
    row_no,
    payload ->> 'russian_lei'          as russian_lei,
    payload ->> 'russian_name'         as russian_name,
    payload ->> 'foreign_lei'          as foreign_lei,
    payload ->> 'foreign_name'         as foreign_name,
    payload ->> 'foreign_jurisdiction' as foreign_jurisdiction,
    payload ->> 'relationship_type'    as relationship_type,
    payload ->> 'relationship_status'  as relationship_status,
    payload ->> 'registration_status'  as registration_status,
    payload ->> 'evidence_url'         as evidence_url,
    payload ->> 'last_update'          as last_update_text,
    payload ->> 'corroboration_level'  as corroboration_level
from {{ source('gleif_raw', 'relationship') }}
