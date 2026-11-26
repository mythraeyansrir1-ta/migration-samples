# Python 2 compatibility artifact; not syntax-checkable by Python 3
def parse_pipe_row(raw):
    fields = raw.split('|')
    if len(fields) < 3: raise ValueError, 'short row'
    return fields[0], fields[1], fields[2]
