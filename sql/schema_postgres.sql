--
-- PostgreSQL database dump
--

\restrict 5oKCqiT50wVQFVPZXLJmTSADiy8uC3A9wMJSBcy1WuZezQUUUTgEQDQddTBPbUN

-- Dumped from database version 16.16 (Debian 16.16-1.pgdg13+1)
-- Dumped by pg_dump version 16.16 (Debian 16.16-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: customers; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.customers (
    customer_id character varying(50) NOT NULL,
    customer_unique_id character varying(50),
    zip_code_prefix character varying(10),
    city character varying(100),
    state character varying(10)
);


--
-- Name: etl_audit_log; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.etl_audit_log (
    id bigint NOT NULL,
    run_id character varying(100),
    stage character varying(50),
    source character varying(100),
    rows_in bigint DEFAULT 0,
    rows_ok bigint DEFAULT 0,
    rows_rejected bigint DEFAULT 0,
    reason text,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: etl_audit_log_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.etl_audit_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: etl_audit_log_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.etl_audit_log_id_seq OWNED BY public.etl_audit_log.id;


--
-- Name: kafka_processed_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.kafka_processed_events (
    event_id character varying(128) NOT NULL,
    topic character varying(64) NOT NULL,
    processed_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL
);


--
-- Name: order_items; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.order_items (
    order_id character varying(50) NOT NULL,
    order_item_id integer NOT NULL,
    product_id character varying(50) NOT NULL,
    seller_id character varying(50) NOT NULL,
    shipping_limit_ts timestamp without time zone,
    price numeric(12,2),
    freight_value numeric(12,2)
);


--
-- Name: order_payments; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.order_payments (
    order_id character varying(50) NOT NULL,
    payment_sequential integer NOT NULL,
    payment_type character varying(50),
    installments integer,
    payment_value numeric(12,2)
);


--
-- Name: orders; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.orders (
    order_id character varying(50) NOT NULL,
    customer_id character varying(50) NOT NULL,
    order_status character varying(30),
    purchase_ts timestamp without time zone,
    approved_ts timestamp without time zone,
    ingested_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: rejected_records; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.rejected_records (
    id bigint NOT NULL,
    run_id character varying(100),
    stage character varying(50),
    source character varying(100),
    record_key character varying(150),
    reason text,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: rejected_records_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.rejected_records_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rejected_records_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.rejected_records_id_seq OWNED BY public.rejected_records.id;


--
-- Name: sales_per_minute; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sales_per_minute (
    minute_bucket timestamp without time zone NOT NULL,
    order_count bigint DEFAULT 0,
    items_sold bigint DEFAULT 0,
    revenue numeric(14,2) DEFAULT 0
);


--
-- Name: sellers; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.sellers (
    seller_id character varying(50) NOT NULL,
    zip_code_prefix character varying(10),
    city character varying(100),
    state character varying(10)
);


--
-- Name: shipments; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.shipments (
    order_id character varying(50) NOT NULL,
    carrier_pickup_ts timestamp without time zone,
    delivered_customer_ts timestamp without time zone,
    estimated_delivery_ts timestamp without time zone,
    shipping_status character varying(30),
    delay_days integer
);


--
-- Name: etl_audit_log id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.etl_audit_log ALTER COLUMN id SET DEFAULT nextval('public.etl_audit_log_id_seq'::regclass);


--
-- Name: rejected_records id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.rejected_records ALTER COLUMN id SET DEFAULT nextval('public.rejected_records_id_seq'::regclass);


--
-- Name: customers customers_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.customers
    ADD CONSTRAINT customers_pkey PRIMARY KEY (customer_id);


--
-- Name: etl_audit_log etl_audit_log_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.etl_audit_log
    ADD CONSTRAINT etl_audit_log_pkey PRIMARY KEY (id);


--
-- Name: kafka_processed_events kafka_processed_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.kafka_processed_events
    ADD CONSTRAINT kafka_processed_events_pkey PRIMARY KEY (event_id);


--
-- Name: order_items order_items_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.order_items
    ADD CONSTRAINT order_items_pkey PRIMARY KEY (order_id, order_item_id);


--
-- Name: order_payments order_payments_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.order_payments
    ADD CONSTRAINT order_payments_pkey PRIMARY KEY (order_id, payment_sequential);


--
-- Name: orders orders_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT orders_pkey PRIMARY KEY (order_id);


--
-- Name: rejected_records rejected_records_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.rejected_records
    ADD CONSTRAINT rejected_records_pkey PRIMARY KEY (id);


--
-- Name: sales_per_minute sales_per_minute_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sales_per_minute
    ADD CONSTRAINT sales_per_minute_pkey PRIMARY KEY (minute_bucket);


--
-- Name: sellers sellers_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.sellers
    ADD CONSTRAINT sellers_pkey PRIMARY KEY (seller_id);


--
-- Name: shipments shipments_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.shipments
    ADD CONSTRAINT shipments_pkey PRIMARY KEY (order_id);


--
-- Name: idx_audit_run; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_run ON public.etl_audit_log USING btree (run_id);


--
-- Name: idx_customers_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_customers_unique ON public.customers USING btree (customer_unique_id);


--
-- Name: idx_items_product; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_items_product ON public.order_items USING btree (product_id);


--
-- Name: idx_items_seller; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_items_seller ON public.order_items USING btree (seller_id);


--
-- Name: idx_orders_ingested; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_orders_ingested ON public.orders USING btree (ingested_at);


--
-- Name: idx_orders_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_orders_status ON public.orders USING btree (order_status);


--
-- Name: idx_rejected_run; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_rejected_run ON public.rejected_records USING btree (run_id);


--
-- Name: idx_shipments_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_shipments_status ON public.shipments USING btree (shipping_status);


--
-- Name: order_items fk_items_orders; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.order_items
    ADD CONSTRAINT fk_items_orders FOREIGN KEY (order_id) REFERENCES public.orders(order_id);


--
-- Name: order_items fk_items_sellers; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.order_items
    ADD CONSTRAINT fk_items_sellers FOREIGN KEY (seller_id) REFERENCES public.sellers(seller_id);


--
-- Name: orders fk_orders_customers; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.orders
    ADD CONSTRAINT fk_orders_customers FOREIGN KEY (customer_id) REFERENCES public.customers(customer_id);


--
-- Name: order_payments fk_payments_orders; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.order_payments
    ADD CONSTRAINT fk_payments_orders FOREIGN KEY (order_id) REFERENCES public.orders(order_id);


--
-- Name: shipments fk_shipments_orders; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.shipments
    ADD CONSTRAINT fk_shipments_orders FOREIGN KEY (order_id) REFERENCES public.orders(order_id);


--
-- PostgreSQL database dump complete
--

\unrestrict 5oKCqiT50wVQFVPZXLJmTSADiy8uC3A9wMJSBcy1WuZezQUUUTgEQDQddTBPbUN

