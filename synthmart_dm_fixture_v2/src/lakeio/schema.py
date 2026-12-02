import yaml

_SPARK_TO_HIVE = {"StringType": "string", "DoubleType": "double", "IntegerType": "int", "LongType": "bigint",
                  "DateType": "date", "TimestampType": "timestamp", "FloatType": "float", "BooleanType": "boolean"}


def create_schema_dict(df, database, table, location, partitions=None, comment=""):
    """Builds a schema-yml dict (databases/tables) from a DataFrame schema."""
    partitions = partitions or []
    fields = []
    for f in df.schema.fields:
        if f.name in partitions:
            continue
        typ = _SPARK_TO_HIVE.get(type(f.dataType).__name__, f.dataType.simpleString())
        fields.append({"name": f.name.lower(), "type": typ})
    return {
        "databases": [{"name": database, "comment": comment}],
        "tables": [{
            "name": table, "database": database, "comment": comment, "location": location,
            "stored_as": "parquet", "external": "true",
            "partitions": [{"name": p, "type": "string"} for p in partitions],
            "fields": fields,
        }],
    }


def write_schema_from_df(schema_dict, path):
    with open(path, "w") as fh:
        yaml.safe_dump(schema_dict, fh, default_flow_style=False, sort_keys=False)
    return path
