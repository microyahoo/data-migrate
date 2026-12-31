package agentcontract

// Diff manifest command phases are wire values carried by the Agent control
// protocol. Keep them shared by the Server command builder and Agent executor.
// Diff list types are wire values shared by the Server that validates a request
// and the Agent that lists or filters for it. Keeping one spelling avoids the
// "file_list" vs a differently-cased constant drift that a string literal on
// each side invites.
const (
	DiffListTypeFiles = "file_list"
	DiffListTypeDirs  = "dir_list"
	DiffListTypeAll   = "all_files"
)

const (
	DiffInventoryPhaseList    = "list"
	DiffInventoryPhasePrepare = "prepare"
	DiffInventoryPhaseUpload  = "upload"
	// DiffInventoryPhaseMaterialize 只物化 selection（file_list 跳过 list 时用），
	// 不遍历目录。返回 DiffInventoryResult.LocalPath = <workDir>/selection.txt。
	DiffInventoryPhaseMaterialize = "materialize"

	DiffManifestPhaseSort       = "sort"
	DiffManifestPhaseStage      = "stage"
	DiffManifestPhaseStageProbe = "stage_probe"
	DiffManifestPhaseCompare    = "compare"
	// DiffManifestPhaseSortExport 产出有序且唯一的路径清单。
	//
	// 导出清单不用它（改用 export_attrs，后者不排序）；差异清单用它，
	// 因为 comm 要求输入有序且唯一。见 plan §4.10.7。当前唯一的调用方是
	// 集成测试 —— 不要因为它"没有生产调用点"就删掉。
	DiffManifestPhaseSortExport     = "sort_export"
	DiffManifestPhaseSortAndCompare = "sort_and_compare"
	// DiffManifestPhaseExportAttrs 读路径清单，逐条 lstat 写 TSV，可选算 MD5。
	// 导出清单用它替代 sort_export；差异清单在 comm 之后用它算 both 组属性。
	DiffManifestPhaseExportAttrs = "export_attrs"
)
