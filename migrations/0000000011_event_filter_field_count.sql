-- Dispatch and new waits use this table: give up on its lock soon and try again later
-- (applyMigration()), so the statements queued behind it can run
set local lock_timeout = '2s';

-- The number of fields of a term's filter, or fewer: 1 has dispatch look the filter up by this
-- term whatever else the event matches, as before. Terms that exist already, of waits and listens
-- that end sooner or later, keep that.
alter table pgconductor._private_event_filter_terms
    add column if not exists field_count smallint not null default 1;

-- Sets it for waits and listens. Worker registration inserts its triggers in the statement that
-- inserts their terms, so they are not found here and keep 1; there is one per trigger in the code,
-- not one per execution.
create or replace function pgconductor._private_set_filter_field_count()
returns trigger
language plpgsql
volatile
set search_path to ''
as $function$
begin
    select subscription.required_field_count
    into new.field_count
    from pgconductor._private_custom_event_subscriptions subscription
    where subscription.id = new.subscription_id;

    new.field_count := coalesce(new.field_count, 1);
    return new;
end;
$function$;

create or replace trigger set_filter_field_count
    before insert on pgconductor._private_event_filter_terms
    for each row execute function pgconductor._private_set_filter_field_count();

-- dispatch reads the exact terms of filters with up to a number of fields
drop index if exists pgconductor.idx_event_filter_term_exact_text;
create index idx_event_filter_term_exact_text
    on pgconductor._private_event_filter_terms
       (event_key collate "C", field_name collate "C", text_value collate "C", field_count,
        subscription_id)
    where operator = 'exact' and scalar_type = 'string';
drop index if exists pgconductor.idx_event_filter_term_exact_number;
create index idx_event_filter_term_exact_number
    on pgconductor._private_event_filter_terms
       (event_key, field_name, number_value, field_count, subscription_id)
    where operator = 'exact' and scalar_type = 'number';
drop index if exists pgconductor.idx_event_filter_term_exact_boolean;
create index idx_event_filter_term_exact_boolean
    on pgconductor._private_event_filter_terms
       (event_key, field_name, boolean_value, field_count, subscription_id)
    where operator = 'exact' and scalar_type = 'boolean';
drop index if exists pgconductor.idx_event_filter_term_exact_null;
create index idx_event_filter_term_exact_null
    on pgconductor._private_event_filter_terms
       (event_key, field_name, field_count, subscription_id)
    where operator = 'exact' and scalar_type = 'null';
