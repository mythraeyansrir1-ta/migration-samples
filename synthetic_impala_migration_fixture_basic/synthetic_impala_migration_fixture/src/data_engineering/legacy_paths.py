import os
def source_path(dataset):
    return '/warehouse/legacy/%s/dt=%s' % (dataset, os.environ.get('RUN_DATE','19700101'))
