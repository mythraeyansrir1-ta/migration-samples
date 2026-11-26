from decimal import Decimal, InvalidOperation
def convert_amount(amount, currency, rates, scale=2):
    if amount is None: return None
    try: value=Decimal(str(amount))
    except InvalidOperation: raise ValueError("invalid amount")
    if currency == "USD": rate=Decimal("1")
    else:
        rate=rates.get(currency)
        if rate is None: raise ValueError("missing FX rate for %s" % currency)
        rate=Decimal(str(rate))
    return (value*rate).quantize(Decimal("1."+"0"*scale))
