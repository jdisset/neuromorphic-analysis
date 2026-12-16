from .admission import Origin
from .channels import CHANNEL_CONTEXT
from .supervisor import supervised_edge
from .commands import Job, DataPipe, Schedule
from .conditions import CONDITION_CONTEXT
from .edges import EDGE_CONTEXT
from .executables import ComposeExec, DraconExec, PipelineExec, ShellExec
from .filters import BUILTIN_FILTERS, FILTER_CONTEXT
from .operations import OPERATION_CONTEXT
from .pipeline import ExecutionConfig, Pipeline
from .hosts import ContainerHost, Host, SSHHost

BROODMON_CONTEXT: dict[str, object] = {
    **FILTER_CONTEXT,
    **CONDITION_CONTEXT,
    **OPERATION_CONTEXT,
    **CHANNEL_CONTEXT,
    **EDGE_CONTEXT,
    **BUILTIN_FILTERS,
    "Job": Job,
    "Schedule": Schedule,
    "Host": Host,
    "SSHHost": SSHHost,
    "ContainerHost": ContainerHost,
    "DataPipe": DataPipe,
    "Pipeline": Pipeline,
    "ExecutionConfig": ExecutionConfig,
    "ShellExec": ShellExec,
    "PipelineExec": PipelineExec,
    "DraconExec": DraconExec,
    "ComposeExec": ComposeExec,
    "Supervised": supervised_edge,
    "Origin": Origin,
}
