-- таблица 1 - все записи с дубликатами--
create table raw_events(
	delivery_id bigint generated always as identity primary key,
	event_id bigint not null,
	event_type text not null,
	event_time timestamptz not null,
	received_at timestamptz not  null,
	user_id bigint not null,
	product_id bigint not null);

    -- таблица 2 - уникальные записи--
create table processed_events(
	event_id bigint primary key,
	event_type text not null,
	event_time timestamptz not null,
	received_at timestamptz not null,
	user_id bigint not null,
	product_id bigint not null);

    create table realtime_metrics(
	event_date DATE not null,
	event_type text not null,
	event_count bigint default 0 not null,
	primary key(event_date,event_type));

    -- таблица 4 - Batch --
create table daily_metrics(
	event_date date not null,
	event_type text not null,
	event_count bigint default 0 not null,
	primary key (event_date, event_type));