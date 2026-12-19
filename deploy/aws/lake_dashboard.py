"""Create or update the MINDS data lake's Quick Sight dashboard.

It creates an Athena data source (with the lake stack's Quick Sight role), two direct-query datasets
(clinical and cases), and a dashboard with two sheets:
- Clinical: patients by year of death, cause of death, sex at birth, ethnicity, tumor classification,
  and progression or recurrence, filtered by project and primary site
- Sources: patients in GDC, PDC and IDC, and how many have data in each combination of them

Lake Formation checks Quick Sight's Athena queries against the Quick Sight user, not the data
source's role, so the script also grants the owner SELECT on the lake's tables. Grant other
dashboard users the same way:

    aws lakeformation grant-permissions --permissions SELECT DESCRIBE \
      --principal DataLakePrincipalIdentifier=arn:aws:quicksight:<region>:<account>:user/default/<user> \
      --resource '{"Table": {"DatabaseName": "minds", "TableWildcard": {}}}'

Needs a Quick Sight Enterprise subscription, boto3, and a Lake Formation admin to run it. Rerunning
it updates everything in place.

    python deploy/aws/lake_dashboard.py --stack minds-lake --user <Quick Sight user name>
"""

import argparse
import time

import boto3

parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
parser.add_argument("--stack", required=True, help="the lake stack's name")
parser.add_argument("--user", required=True, help="Quick Sight user who owns the dashboard (aws quicksight list-users)")
args = parser.parse_args()

outputs = {
    o["OutputKey"]: o["OutputValue"]
    for o in boto3.client("cloudformation").describe_stacks(StackName=args.stack)["Stacks"][0]["Outputs"]
}
qs = boto3.client("quicksight")
account = boto3.client("sts").get_caller_identity()["Account"]
owner = qs.describe_user(AwsAccountId=account, Namespace="default", UserName=args.user)["User"]["Arn"]
boto3.client("lakeformation").grant_permissions(
    Principal={"DataLakePrincipalIdentifier": owner},
    Resource={"Table": {"DatabaseName": "minds", "TableWildcard": {}}},
    Permissions=["SELECT", "DESCRIBE"],
)

READ = ["quicksight:DescribeDataSource", "quicksight:DescribeDataSourcePermissions", "quicksight:PassDataSource"]
SOURCE_ACTIONS = READ + ["quicksight:UpdateDataSource", "quicksight:DeleteDataSource", "quicksight:UpdateDataSourcePermissions"]
DATASET_ACTIONS = [
    "quicksight:DescribeDataSet", "quicksight:DescribeDataSetPermissions", "quicksight:PassDataSet",
    "quicksight:DescribeIngestion", "quicksight:ListIngestions", "quicksight:UpdateDataSet",
    "quicksight:DeleteDataSet", "quicksight:CreateIngestion", "quicksight:CancelIngestion",
    "quicksight:UpdateDataSetPermissions",
]
DASHBOARD_ACTIONS = [
    "quicksight:DescribeDashboard", "quicksight:ListDashboardVersions", "quicksight:UpdateDashboardPermissions",
    "quicksight:QueryDashboard", "quicksight:UpdateDashboard", "quicksight:DeleteDashboard",
    "quicksight:DescribeDashboardPermissions", "quicksight:UpdateDashboardPublishedVersion",
]
ANALYSIS_ACTIONS = [
    "quicksight:RestoreAnalysis", "quicksight:UpdateAnalysisPermissions", "quicksight:DeleteAnalysis",
    "quicksight:DescribeAnalysisPermissions", "quicksight:QueryAnalysis", "quicksight:DescribeAnalysis",
    "quicksight:UpdateAnalysis",
]


def upsert(kind, ident, actions, **properties):
    """create_<kind>, or update_<kind> if it exists. Returns its ARN."""
    key = {"data_source": "DataSourceId", "data_set": "DataSetId", "dashboard": "DashboardId", "analysis": "AnalysisId"}[kind]
    ids = {"AwsAccountId": account, key: ident}
    try:
        return getattr(qs, f"create_{kind}")(**ids, **properties, Permissions=[{"Principal": owner, "Actions": actions}])["Arn"]
    except qs.exceptions.ResourceExistsException:
        properties.pop("Type", None)  # a data source's type can't change
        updated = getattr(qs, f"update_{kind}")(**ids, **properties)
        if kind == "dashboard":  # an update adds a version; publish it
            version = int(updated["VersionArn"].rsplit("/", 1)[1])
            wait_for_version(ident, version)
            qs.update_dashboard_published_version(AwsAccountId=account, DashboardId=ident, VersionNumber=version)
        return updated["Arn"]


def wait_for_version(ident, version):
    while True:
        status = qs.describe_dashboard(AwsAccountId=account, DashboardId=ident, VersionNumber=version)["Dashboard"]["Version"]["Status"]
        if status.endswith("SUCCESSFUL"):
            return
        if status.endswith("FAILED"):
            raise RuntimeError(f"Dashboard version {version}: {status}")
        time.sleep(2)


source = upsert(
    "data_source", "minds-lake", SOURCE_ACTIONS, Name="MINDS data lake", Type="ATHENA",
    DataSourceParameters={"AthenaParameters": {"WorkGroup": outputs["AthenaWorkgroup"], "RoleArn": outputs["QuickSightRoleArn"]}},
)

CLINICAL = [
    "cases_case_id", "project_project_id", "cases_primary_site", "demographic_year_of_death",
    "demographic_cause_of_death", "demographic_sex_at_birth", "demographic_ethnicity",
    "diagnoses_classification_of_tumor", "diagnoses_progression_or_recurrence",
]
CASES = ["case_submitter_id", "project_id", "primary_site", "sources"]
CASES_INT = ["pdc_studies", "idc_series"]


def dataset(table, columns, integers=()):
    cols = [{"Name": c, "Type": "STRING"} for c in columns] + [{"Name": c, "Type": "INTEGER"} for c in integers]
    return upsert(
        "data_set", f"minds-{table}", DATASET_ACTIONS, Name=f"MINDS {table}", ImportMode="DIRECT_QUERY",
        PhysicalTableMap={table: {"RelationalTable": {
            "DataSourceArn": source, "Catalog": "AwsDataCatalog", "Schema": "minds", "Name": table, "InputColumns": cols,
        }}},
    )


datasets = {"clinical": dataset("clinical", CLINICAL), "cases": dataset("cases", CASES, CASES_INT)}


def column(ds, name):
    return {"DataSetIdentifier": ds, "ColumnName": name}


def bar(vid, title, label, ds, dim, patient, by_value=True, limit=12, count="DISTINCT_COUNT"):
    """Bar chart of patients per value of dim (nulls left out), largest first or in dim's order."""
    sort = {"FieldSort": {"FieldId": f"{vid}-n", "Direction": "DESC"}} if by_value else {"FieldSort": {"FieldId": f"{vid}-dim", "Direction": "ASC"}}
    return {"BarChartVisual": {
        "VisualId": vid,
        "Title": {"Visibility": "VISIBLE", "FormatText": {"PlainText": title}},
        "ChartConfiguration": {
            "FieldWells": {"BarChartAggregatedFieldWells": {
                "Category": [{"CategoricalDimensionField": {"FieldId": f"{vid}-dim", "Column": column(ds, dim)}}],
                "Values": [{"CategoricalMeasureField": {"FieldId": f"{vid}-n", "Column": column(ds, patient), "AggregationFunction": count}}],
            }},
            "Orientation": "HORIZONTAL" if by_value else "VERTICAL",
            "SortConfiguration": {"CategorySort": [sort], "CategoryItemsLimit": {"ItemsLimit": limit, "OtherCategories": "INCLUDE"}},
            "DataLabels": {"Visibility": "VISIBLE"},
            "CategoryLabelOptions": {"AxisLabelOptions": [
                {"CustomLabel": label, "ApplyTo": {"FieldId": f"{vid}-dim", "Column": column(ds, dim)}}]},
            "ValueLabelOptions": {"AxisLabelOptions": [
                {"CustomLabel": "Patients", "ApplyTo": {"FieldId": f"{vid}-n", "Column": column(ds, patient)}}]},
        },
    }}


def without_nulls(sheet, visual):
    """A filter that leaves out the rows where the visual's category is null."""
    chart = visual["BarChartVisual"]
    dim = chart["ChartConfiguration"]["FieldWells"]["BarChartAggregatedFieldWells"]["Category"][0]["CategoricalDimensionField"]
    return {
        "FilterGroupId": f"{chart['VisualId']}-not-null",
        "Filters": [{"CategoryFilter": {"FilterId": f"{chart['VisualId']}-not-null", "Column": dim["Column"], "Configuration": {
            # "not equal to a value that never occurs, without nulls": Quick Sight's way to say "not null"
            "CustomFilterConfiguration": {"MatchOperator": "DOES_NOT_EQUAL", "CategoryValue": "(none)", "NullOption": "NON_NULLS_ONLY"}}}}],
        "ScopeConfiguration": {"SelectedSheets": {"SheetVisualScopingConfigurations": [
            {"SheetId": sheet, "Scope": "SELECTED_VISUALS", "VisualIds": [chart["VisualId"]]}]}},
        "Status": "ENABLED",
        "CrossDataset": "SINGLE_DATASET",
    }


def kpi(vid, title, ds, patient):
    return {"KPIVisual": {
        "VisualId": vid,
        "Title": {"Visibility": "VISIBLE", "FormatText": {"PlainText": title}},
        "ChartConfiguration": {"FieldWells": {"Values": [{"CategoricalMeasureField": {
            "FieldId": f"{vid}-n", "Column": column(ds, patient), "AggregationFunction": "COUNT"}}]}},
    }}


def grid(visuals, span=12, height=10):
    """Visuals three to a row (Quick Sight's grid is 36 columns wide)."""
    ids = [next(iter(v.values()))["VisualId"] for v in visuals]
    return [{"Configuration": {"GridLayout": {"Elements": [
        {"ElementId": i, "ElementType": "VISUAL", "ColumnSpan": span, "RowSpan": height} for i in ids
    ]}}}]


def dropdown(ds, sheet, name, title):
    """A multi-select filter on one column, for every visual on the sheet."""
    filter_id = f"{sheet}-{name}"
    group = {
        "FilterGroupId": filter_id,
        "Filters": [{"CategoryFilter": {"FilterId": filter_id, "Column": column(ds, name), "Configuration": {
            "FilterListConfiguration": {"MatchOperator": "CONTAINS", "SelectAllOptions": "FILTER_ALL_VALUES"}}}}],
        "ScopeConfiguration": {"SelectedSheets": {"SheetVisualScopingConfigurations": [{"SheetId": sheet, "Scope": "ALL_VISUALS"}]}},
        "Status": "ENABLED",
        "CrossDataset": "SINGLE_DATASET",
    }
    control = {"Dropdown": {"FilterControlId": f"{filter_id}-control", "Title": title, "SourceFilterId": filter_id, "Type": "MULTI_SELECT"}}
    return group, control


clinical = [
    bar("year-of-death", "Patients by year of death", "Year of death", "clinical", "demographic_year_of_death", "cases_case_id", by_value=False, limit=60),
    bar("cause-of-death", "Patients by cause of death", "Cause of death", "clinical", "demographic_cause_of_death", "cases_case_id"),
    bar("sex", "Patients by sex at birth", "Sex at birth", "clinical", "demographic_sex_at_birth", "cases_case_id"),
    bar("ethnicity", "Patients by ethnicity", "Ethnicity", "clinical", "demographic_ethnicity", "cases_case_id"),
    bar("classification", "Patients by tumor classification", "Tumor classification", "clinical", "diagnoses_classification_of_tumor", "cases_case_id"),
    bar("progression", "Patients by progression or recurrence", "Progression or recurrence", "clinical", "diagnoses_progression_or_recurrence", "cases_case_id"),
]
sources = [  # the cases table has one row per patient
    kpi("patients", "Patients in GDC, PDC or IDC", "cases", "case_submitter_id"),
    bar("combinations", "Patients by the sources that have their data", "Sources", "cases", "sources", "case_submitter_id", count="COUNT"),
    bar("projects", "GDC projects with the most patients", "GDC project", "cases", "project_id", "case_submitter_id", limit=15, count="COUNT"),
]
project_filter, project_control = dropdown("clinical", "clinical", "project_project_id", "Project")
site_filter, site_control = dropdown("clinical", "clinical", "cases_primary_site", "Primary site")

definition = {
    "DataSetIdentifierDeclarations": [{"Identifier": k, "DataSetArn": v} for k, v in datasets.items()],
    "Sheets": [
        {"SheetId": "clinical", "Name": "Clinical", "Visuals": clinical, "Layouts": grid(clinical),
         "FilterControls": [project_control, site_control]},
        {"SheetId": "sources", "Name": "Sources", "Visuals": sources, "Layouts": grid(sources)},
    ],
    "FilterGroups": [project_filter, site_filter]
    + [without_nulls("clinical", v) for v in clinical]
    + [without_nulls("sources", v) for v in sources if "BarChartVisual" in v],
}

dashboard = upsert(
    "dashboard", "minds-lake", DASHBOARD_ACTIONS, Name="MINDS data lake", Definition=definition,
    DashboardPublishOptions={"AdHocFilteringOption": {"AvailabilityStatus": "ENABLED"}},
)
# The analysis is the editable copy of the dashboard
upsert("analysis", "minds-lake", ANALYSIS_ACTIONS, Name="MINDS data lake", Definition=definition)
print(dashboard)
