from metasmith.data import GetDefaultManager
from metasmith.models import ArtifactPointer

config = dict(
    
)
dataManager = GetDefaultManager(config)

dataManager.Prepare([
    ArtifactPointer("globus", "https://app.globus.org/file-manager?origin_id=<globus-id>&origin_path=%2F")
])
