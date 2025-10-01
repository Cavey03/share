# finance_period.py
from datetime import date, timedelta
import calendar

def last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """
    weekday: 0=Monday ... 6=Sunday
    returns the last 'weekday' date in the given month.
    """
    last_day = date(year, month, calendar.monthrange(year, month)[1])
    delta = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=delta)

def first_day_of_month(year:int, month:int) -> date:
    return date(year, month, 1)

def prev_month(year:int, month:int):
    if month == 1:
        return year-1, 12
    return year, month-1

def financial_period_for_date(dt: date) -> str:
    """
    Determine the financial month label YYYYMM for the date dt.
    Rule: financial month boundaries are defined by
      - the last Saturday of the previous calendar month (call it start_prev_sat)
      - and the last Friday of the calendar month (call it end_last_friday)
    A date belongs to the financial month M if it is > start_prev_sat and <= end_last_friday
    That means the financial month M represents dates between:
      (last Saturday of month M-1, last Friday of month M]
    We return the label for month M in format 'YYYYMM'.
    """
    y = dt.year
    m = dt.month

    # Candidate months we'll test: current calendar month (m) and previous month (m-1) and next month (m+1)
    candidates = []
    for offset in (-1, 0, 1):
        # compute candidate month
        cy = y
        cm = m + offset
        if cm < 1:
            cy -= 1
            cm += 12
        elif cm > 12:
            cy += 1
            cm -= 12
        candidates.append((cy, cm))

    for cy, cm in candidates:
        # boundary: last Saturday of previous calendar month (for candidate cm)
        py, pm = prev_month(cy, cm)
        # last saturday of pm
        last_sat_prev = last_weekday_of_month(py, pm, 5)  # 5 -> Saturday
        # last friday of candidate month
        last_fri = last_weekday_of_month(cy, cm, 4)  # 4 -> Friday

        # membership: dt > last_sat_prev AND dt <= last_fri
        if (dt > last_sat_prev) and (dt <= last_fri):
            return f"{cy}{cm:02d}"

    # Fallback: if none matched (shouldn't happen), assign calendar month label
    return f"{y}{m:02d}"


if __name__ == "__main__":
    # quick check
    import datetime
    samples = [
        datetime.date(2025,9,30),
        datetime.date(2025,9,26),
        datetime.date(2025,10,1),
        datetime.date(2025,9,27)
    ]
    for s in samples:
        print(s, financial_period_for_date(s))
