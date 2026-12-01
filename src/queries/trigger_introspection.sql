-- Introspect triggers on user relations and their associated functions
-- This query finds all triggers on relations in user schemas and gets details
-- about the trigger functions that could raise exceptions

with user_tables as (
    -- Every user relation that can carry a trigger: ordinary, partitioned and
    -- foreign tables, and views (INSTEAD OF triggers).
    select c.oid as table_oid,
           n.nspname as schema_name,
           c.relname as table_name
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    where n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')
      and c.relkind in ('r', 'p', 'f', 'v')
),
trigger_details as (
    -- Get trigger information with the events decoded from tgtype
    -- (bit 4 INSERT, 8 DELETE, 16 UPDATE). A trigger of any timing or level
    -- (bit 1 ROW, 2 BEFORE, 64 INSTEAD OF) can fail the statement that fires
    -- it; `before_row` singles out the ones that can also change the row being
    -- written. TRUNCATE triggers (bit 32) are not reported: TRUNCATE is not
    -- analyzed.
    select t.oid as trigger_oid,
           t.tgname as trigger_name,
           t.tgrelid as table_oid,
           t.tgfoid as function_oid,
           array_remove(array[
               case when (t.tgtype & 4) != 0 then 'INSERT' end,
               case when (t.tgtype & 8) != 0 then 'DELETE' end,
               case when (t.tgtype & 16) != 0 then 'UPDATE' end
           ], null) as events,
           -- `UPDATE OF a, b`: the columns whose assignment fires the trigger
           -- for an UPDATE; null for a trigger that fires on any UPDATE. A
           -- listed generated column also fires for the columns it is computed
           -- from (the dependency is recorded on the column default from
           -- Postgres 15, on the column itself before).
           (select array_agg(distinct a.attname::text)
            from unnest(t.tgattr::int2[]) as listed(attnum)
            cross join lateral (
                select listed.attnum
                union
                select d.refobjsubid
                from pg_attribute g
                join pg_attrdef ad on ad.adrelid = g.attrelid and ad.adnum = g.attnum
                join pg_depend d
                  on ((d.classid = 'pg_attrdef'::regclass and d.objid = ad.oid)
                      or (d.classid = 'pg_class'::regclass and d.objid = g.attrelid
                          and d.objsubid = g.attnum))
                 and d.refclassid = 'pg_class'::regclass
                 and d.refobjid = g.attrelid
                 and d.refobjsubid > 0
                where g.attrelid = t.tgrelid
                  and g.attnum = listed.attnum
                  and g.attgenerated <> ''
            ) as firing(attnum)
            join pg_attribute a on a.attrelid = t.tgrelid and a.attnum = firing.attnum
           ) as update_of,
           (t.tgtype & 1) != 0 and (t.tgtype & 2) != 0 as before_row,
           t.tgenabled as is_enabled
    from pg_trigger t
    where not t.tgisinternal  -- exclude internal constraint triggers
),
trigger_functions as (
    -- Get function details for trigger functions
    select p.oid as function_oid,
           p.proname as function_name,
           pg_get_functiondef(p.oid) as function_definition,
           l.lanname as function_language,
           n.nspname as function_schema
    from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace
    join pg_language l on l.oid = p.prolang
    where p.prorettype = (select oid from pg_type where typname = 'trigger')
)
select ut.schema_name,
       ut.table_name,
       ut.table_oid,
       td.trigger_name,
       td.trigger_oid,
       td.events,
       td.update_of,
       td.before_row,
       tf.function_name,
       tf.function_schema,
       tf.function_definition,
       tf.function_language
from user_tables ut
join trigger_details td on td.table_oid = ut.table_oid
join trigger_functions tf on tf.function_oid = td.function_oid
where td.is_enabled != 'D'  -- exclude disabled triggers
order by ut.schema_name, ut.table_name, td.trigger_name;