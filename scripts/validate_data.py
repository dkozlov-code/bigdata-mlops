import gzip

import great_expectations as gx
import pandas as pd

with gzip.open("data/hourly.csv.gz", "rt") as source:
    frame = pd.read_csv(source)

context = gx.get_context(mode="ephemeral")
asset = context.data_sources.add_pandas("tlc").add_dataframe_asset("hourly")
batch = asset.add_batch_definition_whole_dataframe("all")
suite = context.suites.add(gx.ExpectationSuite(name="hourly_contract"))
for expectation in (
    gx.expectations.ExpectTableColumnsToMatchOrderedList(column_list=["timestamp", "trips"]),
    gx.expectations.ExpectColumnValuesToBeUnique(column="timestamp"),
    gx.expectations.ExpectColumnValuesToNotBeNull(column="timestamp"),
    gx.expectations.ExpectColumnValuesToMatchStrftimeFormat(column="timestamp", strftime_format="%Y-%m-%d %H:%M:%S"),
    gx.expectations.ExpectColumnValuesToNotBeNull(column="trips"),
    gx.expectations.ExpectColumnValuesToBeBetween(column="trips", min_value=1),
    gx.expectations.ExpectTableRowCountToEqual(value=2183),
):
    suite.add_expectation(expectation)
validation = context.validation_definitions.add(gx.ValidationDefinition(name="tlc_validate", data=batch, suite=suite))
result = validation.run(batch_parameters={"dataframe": frame})
print(result.statistics)
if not result.success:
    raise SystemExit(1)
