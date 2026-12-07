create table public.t (
    id1 int,
    id2 int,
    name varchar(256),
    constraint pk_t primary key (id1, id2)
);
create table public.k8s (
    id1 int,
    id2 int,
    name varchar(256) not null
);
create table public.k8s_failover (
    id1 int,
    id2 int,
    name varchar(256)
);
create table public.k8s_killpod (
    id1 int,
    id2 int,
    name varchar(256)
);
create table public.sig_term (
    id1 int,
    id2 int,
    name varchar(256)
);
create table public.big (image bytea);
