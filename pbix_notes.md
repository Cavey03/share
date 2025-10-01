Power BI notes:

Data sources:
- exports/sales_monthly.csv  => table: SalesMonthly
- exports/recent_payments.csv => table: RecentPayments
- Optionally import customers/products from Mongo (export to CSV similarly)

Suggested model:
- SalesMonthly [fin_period (text), total_sales (decimal), invoices (int)]

DAX Measures (copy to Power BI):
Total Sales = SUM(SalesMonthly[total_sales])

Invoices Count = SUM(SalesMonthly[invoices])

Sales MTD =
VAR CurrentFP = MAX(SalesMonthly[fin_period])
RETURN
CALCULATE([Total Sales], FILTER(SalesMonthly, SalesMonthly[fin_period] = CurrentFP))

YoY% =
VAR ThisPeriod = [Total Sales]
VAR PrevPeriod = CALCULATE([Total Sales], FILTER(SalesMonthly, SalesMonthly[fin_period] = FORMAT(DATEVALUE(LEFT(MAX(SalesMonthly[fin_period]),4) & "-" & RIGHT(MAX(SalesMonthly[fin_period]),2) & "-01") - 365,"YYYYMM")))
RETURN
DIVIDE(ThisPeriod - PrevPeriod, PrevPeriod, 0)

Notes:
- Use fin_period as a text YYYYMM axis. For sorting, create a numeric column Year = LEFT(fin_period,4), Month = RIGHT(fin_period,2).
- For live payments feed: import recent_payments.csv; create a table visual and refresh manually or use Power BI Service scheduled refresh.
- Build slicers: fin_period, region (if customers exported).
- Create KPI cards: Total Sales (YTD), MTD Sales, Avg Invoice Value (Total Sales / Invoices Count).
