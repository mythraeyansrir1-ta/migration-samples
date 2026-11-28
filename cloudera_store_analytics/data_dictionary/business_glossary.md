# Business glossary

Owner: Retail Data Engineering with Retail BI · Applies to: all tables of the SynthMart Retail
Analytics Data Mart · Related: generated table pages `data_dictionary/synth_*.md`,
[docs/data_model.md](../docs/data_model.md).

Definitions below are the ones **implemented** in the code. Where a rule has a number (BR-xx) it is
implemented in `src/store_analytics/common/business_rules.py`; parameters come from the `business:`
section of `config/base.yaml` unless noted. Percentages in tables are percent units (31.25 = 31.25 %);
probabilities and shares used inside models are fractions (0..1).

---

## Calendar

**4-5-4 retail calendar (fiscal calendar)**
SynthMart's fiscal year is split into 12 periods of 4, 5 and 4 weeks per quarter (P1 = 4 weeks, P2 = 5,
P3 = 4, ...). Weeks run **Sunday to Saturday**. Fiscal year N starts on the Sunday closest to February 1
of calendar year N (FY2023 = 2023-01-29 .. 2024-02-03; FY2024 starts 2024-02-04). Implemented in
`common/date_utils.py` and materialised in `synth_core.dim_date`. Config: `fiscal_year_start_month: 2`,
`fiscal_calendar_pattern: "4-5-4"`, `week_start_day: SUNDAY`.

**53-week year**
Every five to six years the fiscal year has 53 weeks; the extra week belongs to **period 12**
(FY2023 P12 runs 2023-12-31 .. 2024-02-03, 5 weeks plus the extra week).

**Fiscal period id**
`FY` + fiscal year + `P` + two-digit period, e.g. `FY2023P12`. Zero padding makes string order equal to
time order. Partition key of `store_performance_features`, `margin_summary`, `basket_affinity_pairs`
(`period_id`) and `market_basket_recommendations`.

**Retail week / week start**
Sunday-to-Saturday week identified by its Sunday (`week_start_dt`). "Week end" in schedules means
Saturday, the last day of a fiscal week.

**Period end, month end**
Last day of a fiscal period (Saturday) and last calendar day of a month. They drive the period-end and
month-end steps (`is_fiscal_period_end`, `is_month_end` in `common/date_utils.py`).

**Last year (LY), same day last year**
The comparable date one year back is the same weekday **364 days** earlier (`dim_date.same_day_ly_date`),
not the same calendar date. LY values (`ly_net_amt`, `kpi_value_ly`) and year-over-year growth use it.

**Business date / run date**
The trading day the data belongs to. The nightly run processes the previous day; the standard sample
date is 2024-01-15 (FY2023 P12, fiscal week 51).

## Organisation and assortment

**Region**
`R01` Harbor, `R02` Prairie, `R03` Summit, `R04` Coastal (Canadian stores, CAD), `ONL` Online.

**Store format**
`HYPER`, `SUPER`, `EXPRESS`, `ONLINE_DC`. Store `S0900` is the online fulfilment DC; distribution
centres `DC01`-`DC04` hold DC inventory (`location_type = DC`), which is not store stock.

**Channel**
`STORE` (POS receipts), `WEB` (web store orders) and `APP` (mobile app orders). Derived from the source
system (`channel_from_source`).

**Merchandise hierarchy**
Department (`D10` Grocery ... `D80` Pharmacy) > category (`C` + 4 digits) > subcategory (`S` + 6
digits) > SKU (`SKU` + 7 digits). Versioned in `dim_product` (SCD2), so a hierarchy re-org does not
rewrite history in the facts.

**Private label**
SynthMart own brand items ("SynthMart Select"), `private_label_flag`.

**Comparable store ("comp store")** - BR-10
A store is comparable once it has traded for **13 complete fiscal periods**
(`comparable_store_min_periods`) before the as-of date. The opening period counts only if the store
opened on its first day; closed stores are never comparable. `dim_store.is_comparable` is recomputed per
fiscal period. LY figures in `daily_store_sales` are only filled for comparable stores.

**Comparable (comp) sales growth**
Net sales growth versus LY over comparable stores only (`comp_sales_growth_pct`,
`net_sales_growth_pct` KPI, target 3.5 %).

## Sales measures

**Transaction / receipt / order**
One POS receipt (`txn_id`, `T` + store + date + sequence) or one web/app order (`W` + 10 digits). Types
SALE, RETURN, VOID and NO_SALE (no lines). Re-sent receipts are de-duplicated in staging.

**Gross sales**
Quantity x unit price before discounts (`gross_amt`).

**Discount**
Line-level discounts plus transaction-level discounts (coupons) **allocated** to the lines pro rata to
gross amount, rounded to cents with the remainder on the largest line, so lines always add up to the
receipt (`allocated_txn_discount_amt`). Example: lines of 6.00 and 4.00 with a 1.00 coupon get 0.60 and
0.40.

**Net sales**
Gross sales minus all discounts, excluding tax (`net_amt`). Amounts are in store currency; `*_usd`
columns are converted to the base currency.

**Tax**
Computed by tax code and region from `business.tax_rates` (FOOD, EXEMPT and RX are 0; Canada 13 %).

**Cost, margin, gross margin %**
Cost = units x landed unit cost valid for the product version (USD). Margin = net sales - cost. Gross
margin % = margin / net sales x 100 (KPI target 31 %).

**Average ticket, units per transaction (UPT)**
Net sales / transactions and units / transactions.

**Sales per square foot**
Net sales of a period / selling area of the store (store performance features).

**Base currency, FX rate, carried-forward rate**
Base currency is USD. Daily rates come from the finance system on weekdays only; weekend and holiday
rates are the last available rate **carried forward** (`stg_fx_rates.is_carried_forward`).

**Late arrival**
A receipt or order delivered after its business date. Up to 7 days late (`late_arrival_window_days`)
it is loaded into its original partition and flagged `is_late_arrival`; older records are rejected and
replayed by hand.

## Returns

**Return**
A refunded line (`RTN` + 9 digits), matched to the original sale within **90 days**
(`return_match_lookback_days`). Returns are booked on the day and at the store/channel that processed
them.

**Return reason group**
Standard reason codes (DAMAGED, DEFECTIVE, NOT_AS_DESCRIBED, WRONG_SIZE, WRONG_ITEM, LATE_DELIVERY,
CHANGED_MIND, NO_RECEIPT, OTHER) grouped for reporting (`return_reason_group`). Free-text reasons from
older kiosks are mapped by `scripts/normalize_return_reason.py` / `stage_returns.py`.

**Return rate**
Returned net amount / net sales x 100 (KPI target 6.5 %, lower is better).

**Fraud-suspect return**
Heuristic flag `fact_returns.is_fraud_suspect` for returns matching a fraud pattern, such as
high-value refunds without receipt or serial returners.

## Customers and loyalty

**SynthRewards, member, loyalty id**
SynthMart's loyalty programme (~40M members). Member id `L` + 9 digits; CRM reference `CRM` + 8 digits
is the customer business key. Anonymous shoppers have no loyalty id.

**Loyalty tier**
BASIC, SILVER, GOLD, PLATINUM; points earned per dollar are multiplied by tier (`loyalty_points_earned`).

**Points ledger, running balance**
Every EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE event of a member with the points balance after the
event (`fact_loyalty_ledger`).

**Loyalty penetration**
Share of transactions made with a loyalty id (`loyalty_txn_pct`; KPI target 62 %).

**Customer 360**
One row per current customer combining profile, RFM, behaviour, LTV, model scores, segment and next best
action (`synth_mart.customer_360`).

**Consent, contact channels**
`marketing_opt_in` is the marketing consent. `contact_channels` lists the channels a customer may be
contacted on: EMAIL when an e-mail hash exists, SMS when opted in and a phone hash exists. Customers
deleted in CRM (`is_deleted`) are excluded from every marketing output.

**RFM (recency, frequency, monetary)** - BR-11, BR-12
Recency = days since the last purchase; frequency = number of transactions; monetary = net spend, over
the last 365 days (`rfm_lookback_days`, plus 90-day variants). Each is scored 1-5 by quintile cut
points (recency inverted: fewer days = higher score). The segment is looked up on the R x FM grid
(FM = rounded mean of F and M): CHAMPIONS, LOYAL, POTENTIAL_LOYALIST, NEW, PROMISING, NEED_ATTENTION,
AT_RISK, HIBERNATING, LOST. Table: `synth_features.customer_rfm_daily`.

**Churn**
A member is considered **churned** after **120 days** without a purchase (`churn_inactivity_days`);
this is the label of the churn model. The LTV history uses a 90-day window for its monthly churn flag
(`customer_ltv_rebuild.params.churn_window_days`).

**Churn score, churn risk band** - BR-14
Calibrated probability (0..1) that a member churns, from the `churn_gbt` model (Platt-calibrated
gradient boosted trees). Bands by lower bound: LOW 0.0, MEDIUM 0.35, HIGH 0.6, CRITICAL 0.8. KPI "churn
high risk %" = share of members in HIGH or CRITICAL (target 12 %).

**Propensity**
Probability that a customer buys from a department in the next period (`propensity_category`, one
probability per department); the score stored is the top department's probability, used for
cross-sell next best actions.

**Next best action (NBA)**
Rule-based action per customer (`NBA_RULES` in `analytics/customer_360_builder.py`, first match
wins): `NO_CONTACT` without marketing consent, `RECENTLY_CONTACTED` for customers contacted in the last 7
days, then e.g. `RETENTION_CALL` / `RETENTION_OFFER` for valuable customers at high churn risk,
`WINBACK_COUPON` for lapsed members, `WELCOME_SERIES` for new members, `TIER_UPGRADE_NUDGE`, and
`CROSS_SELL_<department>` for a strong propensity outside the customer's top category.

**Customer lifetime value (LTV)**
Predicted margin of a customer over the next **36 months**, discounted at **10 % per year**: trailing
12-month margin per month multiplied by an activity-segment multiplier
(`predict_ltv_heuristic`, `predicted_ltv_36m`). Customers inactive for 12 months get 0. LTV deciles
(`ltv_decile`, 10 = highest) are assigned per monthly snapshot.

**Cohort, retention**
Customers grouped by the month of their first purchase (`cohort_month`); retention = share of the
cohort active in each later month (`analysis_cohort_analysis`, export `cohort_retention`).

**Champion / challenger**
The champion model version produces the published scores; a challenger is scored in shadow
(`is_champion = false`) and evaluated weekly. Promotion requires an AUC gain of at least 0.01.

**PSI (population stability index)**
Drift measure comparing the current distribution of a score or feature with a reference
(`feature_validation.population_stability_index`), used by `dq_model_drift`.

## Pricing and promotions

**Regular price, effective price**
Regular price = shelf price without promotion (chain-wide `store_id = ALL` or store specific);
effective price = what the customer pays after the best applicable promotion. Both per SKU x store x day
in `bridge_price_promo_daily`.

**Promotion types**
`PCT_OFF`, `AMT_OFF`, `BOGO`, `BUNDLE` (price promotions) and others from the promo planning tool.
Vendor-funded promotions carry a funding supplier; default supplier funding is 50 % of the discount cost
when terms are missing.

**Baseline**
Units the promoted SKU x store cells would have sold without the promotion, estimated from the clean
days (no other promotion, no clearance) of the **28-day pre-period**, adjusted by the category
seasonality index. The HQL history mode uses a plain pre-window average (RDE-2374).

**Uplift (incremental sales)**
Promo-period units / net sales / margin minus the baseline; uplift % = incremental units / baseline
units x 100.

**Halo effect**
Extra spend in **other categories** brought in by the additional baskets the promotion attracted.

**Cannibalisation**
Sales **lost by non-promoted SKUs of the same category** in the promoted stores during the promotion.

**Post-promotion dip (pantry loading)**
Sales below baseline in the 14 days after the promotion because customers stocked up.

**Promotion ROI** - BR-18
1 + (incremental margin + halo margin - cannibalised margin - dip margin + supplier funding) /
discount cost. Effectiveness bands: HIGHLY_EFFECTIVE (ROI >= 2.0 and uplift >= 25 %), EFFECTIVE (ROI >=
1.25 and uplift >= 10 %), MARGINAL (ROI >= 1.0 or uplift >= 5 %), INEFFECTIVE, INSUFFICIENT_DATA. KPI
target ROI 1.25.

**Price elasticity** - BR-13
Percentage change in units for a 1 % change in price, estimated as the slope of a **log-log**
regression of weekly units on price per SKU x store cluster over a 52-week window (needs at least 12
weeks and 3 distinct prices). Bands by |e|: INELASTIC < 0.8, UNIT_ELASTIC 0.8-1.2, ELASTIC 1.2-3.0,
HIGHLY_ELASTIC > 3.0; INVALID for poor fits (r-squared < 0.10), positive slopes beyond +0.25 or |e| > 10.
**Cross elasticity**: response of a SKU's units to the price of a related SKU (top candidates per SKU).

**Promo sales share**
Share of net sales sold on promotion (`promo_sales_pct`).

## Market basket

**Basket**
The distinct SKUs of one transaction; baskets with 2 to 40 SKUs are analysed (`basket_min_size`,
`basket_max_size`).

**Support, confidence, lift**
Support = share of baskets containing both SKUs; confidence (A -> B) = share of baskets with A that also
contain B; lift = confidence / share of baskets with B (lift > 1 = bought together more often than by
chance). Computed per store cluster and fiscal period in `basket_affinity_pairs`.

**Hot SKU**
A SKU present in a large share of baskets (above `hot_sku_threshold`, 0.5 %); its pairs are salted
across buckets to avoid skew.

**Store cluster**
Group of similar stores from k-means (k = 6) on store performance features: HYPER_DESTINATION,
SUBURBAN_FAMILY, URBAN_CONVENIENCE, VALUE_RURAL, PREMIUM_METRO, LOW_VOLUME_EXPRESS. Cluster `-1` in the
recommendations means chain-wide.

## Inventory and supply chain

**On hand, on order, in transit, reserved, available**
WMS quantities per location and SKU. Available = on hand - reserved (negative counts as zero).

**Stock-out, stock-out rate**
A ranged SKU with no available stock in a store; stock-out rate = share of ranged store x SKU positions
out of stock (KPI target 4 %, lower is better).

**Days of supply (DOS)** - BR-15
Available units / average daily units (trailing 28 days or forecast), 2 decimals, capped at 999.99.
Empty when there is no recent demand.

**Stock-out risk band** - BR-16
CRITICAL when out of stock or DOS below half the supplier lead time, HIGH below the lead time, MEDIUM
below twice the lead time, otherwise LOW. Missing lead times default to 7 days.

**Lead time**
Days from order to receipt for a supplier (`dim_supplier.lead_time_days`, default 7).

**Safety stock, reorder point, EOQ**
Safety stock = z(service level) x standard deviation of demand over the lead time; reorder point =
average daily demand x lead time + safety stock; economic order quantity (EOQ) from annual demand, an
order cost of 45 USD per PO line and a 22 % annual holding cost rate (`analytics/replenishment_analysis.py`).

**Fill rate**
Received quantity / shipped quantity of closed shipments over the last 90 days, per supplier
(`avg_fill_rate_90d`). Supplier scorecard: RED below 90 %, AMBER below 95 % (or late-shipment rate of
20 % / 10 %).

**Late shipment, transit days**
Transit days = receipt date - ship date; a shipment is late when it arrives after the expected date
(`stg_shipments.is_late`).

**ABC classification** - BR-19
SKUs ranked by sales value: A = the SKUs making up the first 80 % of cumulative value, B up to 95 %,
C the tail.

**XYZ classification** - BR-20
By coefficient of variation (CV) of weekly demand: X (stable) CV <= 0.5, Y (variable) <= 1.0, Z
(erratic) above or unknown. Combined as e.g. `AX`, `CZ` in inventory health.

**Overstock, aged stock**
Overstock = more than 120 days of supply; aged = no sale for 8 weeks or more (inventory health flags).

**Supplier rating band** - BR-21
From the 0-5 vendor scorecard rating: PREFERRED >= 4.50, APPROVED >= 3.50, WATCHLIST >= 2.50, PROBATION
below, UNRATED when the ERP has none.

**Demand forecast, MAPE**
Weekly unit forecast per SKU x store for the next 8 weeks (`demand_gbt`). MAPE = mean absolute
percentage error of past forecasts versus actual units (KPI `forecast_mape_pct`, target 28 %, lower is
better).

## Web analytics

**Session**
Sequence of web or app events of one visitor without a gap longer than **30 minutes**
(`session_timeout_minutes`). Sessions are not split at midnight or on a referrer change; a session
belongs to the date it started (`session_dt`), so a visit running past midnight is carried over from
the previous day. Bot traffic (known crawler user agents) is excluded.

**Funnel**
Page views -> product views -> add to cart -> checkout -> order, counted per session in
`fact_web_sessions`.

**Attribution**
Assignment of an order's value to the traffic sources of the sessions before it in
`analysis_attribution`: `last_touch`, `first_touch`, `linear` (1/n per session), `time_decay` (half-life
weighting) and `position_40_20_40` (40 % first, 40 % last, 20 % shared by the middle sessions).

## Reporting and operations

**KPI target, RAG status** - BR-17
Targets from `business.kpi_targets`. GREEN when met, AMBER when missed by no more than the tolerance
(5 % of target by default, per-KPI overrides), RED otherwise.

**Flash sales report**
The daily store sales report read by store managers at 07:00 Eastern.

**SLA breach**
A pipeline or job that started late, ended late, did not run or ran longer than allowed
(`config/sla.yaml`); logged in `synth_audit.sla_breach_log`.

**Data quality rule severity**
CRITICAL (blocking, pages on-call), WARN (e-mail), INFO (logged only).

**Unknown member (`-1`)**
Surrogate key used in facts when the dimension member is missing, so no row is lost in joins.

**SCD2 (slowly changing dimension type 2)**
Dimension that keeps a new row (version) per change with validity timestamps
(`effective_start_ts`, `effective_end_ts`, `is_current`). Used for products and customers.
