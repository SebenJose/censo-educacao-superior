-- Usuário somente leitura para o painel Streamlit (executado por supabase/carga.py).
-- A senha vem da variável PAINEL_DB_PASSWORD (nunca versionada).
-- (o papel painel_leitura é criado/atualizado por supabase/carga.py com a senha de PAINEL_DB_PASSWORD)

grant usage on schema dw to painel_leitura;
grant select on all tables in schema dw to painel_leitura;
alter default privileges in schema dw grant select on tables to painel_leitura;
revoke create on schema dw from painel_leitura;
alter role painel_leitura set default_transaction_read_only = on;
alter role painel_leitura set statement_timeout = '30s';

-- Se o esquema dw for exposto pela API REST do Supabase, a RLS garante só leitura:
do $$
declare t record;
begin
    for t in select tablename from pg_tables where schemaname = 'dw' loop
        execute format('alter table dw.%I enable row level security', t.tablename);
        execute format('drop policy if exists somente_leitura on dw.%I', t.tablename);
        execute format('create policy somente_leitura on dw.%I for select using (true)', t.tablename);
    end loop;
end $$;
