try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:  # matplotlib is only on the workbench image
    plt = None


def plot_roc_curve(fpr, tpr, roc_auc, title="ROC curve"):
    if plt is None:
        print("matplotlib not installed, skipping " + title)
        return None
    fig = plt.figure(figsize=(6, 6))
    plt.plot(fpr, tpr, label="AUC = %0.3f" % roc_auc)
    plt.plot([0, 1], [0, 1], "k--")
    plt.xlabel("False Positive Rate")
    plt.ylabel("True Positive Rate")
    plt.title(title)
    plt.legend(loc="lower right")
    plt.show()
    return fig


def plot_pr_curve(precision, recall, pr_auc, title="Precision-Recall curve"):
    if plt is None:
        print("matplotlib not installed, skipping " + title)
        return None
    fig = plt.figure(figsize=(6, 6))
    plt.plot(recall, precision, label="AUC = %0.3f" % pr_auc)
    plt.xlabel("Recall")
    plt.ylabel("Precision")
    plt.title(title)
    plt.legend(loc="lower left")
    plt.show()
    return fig


def plot_feature_importance(names, importances, top=30):
    if plt is None:
        return None
    pairs = sorted(zip(names, importances), key=lambda x: x[1], reverse=True)[:top]
    fig = plt.figure(figsize=(8, 10))
    plt.barh([p[0] for p in pairs][::-1], [p[1] for p in pairs][::-1])
    plt.title("Feature importance (top " + str(top) + ")")
    plt.show()
    return fig


def plot_confusion_matrix(cm, labels=("0", "1")):
    if plt is None:
        return None
    fig = plt.figure(figsize=(4, 4))
    plt.imshow(cm, cmap="Blues")
    plt.xticks(range(len(labels)), labels)
    plt.yticks(range(len(labels)), labels)
    plt.show()
    return fig
