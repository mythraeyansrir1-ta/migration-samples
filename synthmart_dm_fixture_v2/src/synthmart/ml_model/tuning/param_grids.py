# Parameter grids for tuning. Spark grids are dicts of param name -> values, turned into a
# ParamGridBuilder grid in hyperparameter_search; sklearn grids are looped by hand.

GBT_GRID = {
    "maxDepth": [3, 5, 7],
    "maxIter": [40, 60],
    "stepSize": [0.05, 0.1],
    "subsamplingRate": [0.8],
}

# GBT_GRID_FULL = {
#     "maxDepth": [3, 4, 5, 6, 7, 8],
#     "maxIter": [20, 40, 60, 80, 100],
#     "stepSize": [0.01, 0.05, 0.1, 0.2],
#     "subsamplingRate": [0.6, 0.8, 1.0],
# }
# -> 360 fits x 3 folds, ran for 31 hours, never again

RF_GRID = {
    "numTrees": [100, 200, 300],
    "maxDepth": [6, 8, 10],
    "minInstancesPerNode": [10, 25, 50],
}

SK_RF_GRID = {
    "n_estimators": [150, 300],
    "max_depth": [8, 10, 12],
    "min_samples_leaf": [25, 50, 100],
    "max_features": ["sqrt", 0.3],
}

# OvR logistic regression (train_ovr) - regParam / elasticNet, not wired into the search yet
LR_GRID = {
    "regParam": [0.001, 0.01, 0.1],
    "elasticNetParam": [0.0, 0.5],
}

# random search space (hyperparameter_search.random_search_gbt draws from its own copy of this)
GBT_RANDOM_SPACE = {
    "maxDepth": [3, 4, 5, 6, 7, 8],
    "maxIter": [30, 50, 70, 90],
}

CV_FOLDS = 3
PARALLELISM = 4
TUNING_SAMPLE_FRACTION = 0.25
PRIMARY_METRIC = "areaUnderROC"


def grid_size(grid):
    n = 1
    for v in grid.values():
        n *= len(v)
    return n


def describe(grid, name):
    print("%s: %d combinations" % (name, grid_size(grid)))
    for k, v in grid.items():
        print("   %-22s %s" % (k, v))
