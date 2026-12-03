package report

import (
	"embed"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/aiven/cluster-assess/internal/recommend"
	"github.com/jung-kurt/gofpdf"
	qrcode "github.com/skip2/go-qrcode"
)

//go:embed assets/aiven-logo.png
var logoImage embed.FS

//go:embed assets/aiven-header.png
var headerImage embed.FS

//go:embed assets/DejaVuSans.ttf
var dejaVuSansFont []byte

//go:embed assets/DejaVuSans-Bold.ttf
var dejaVuSansBoldFont []byte

// PDFMetadata holds additional info for the PDF report.
type PDFMetadata struct {
	ClusterUUID    string
	GeneratedAt    string
	ProfileVersion string
	PageSize       string // "A4" or "letter"
	SourceType     string // e.g., "self-managed", "elastic-cloud", "opensearch-aiven"
	Distribution   string // e.g., "elasticsearch", "opensearch"
	SourceVersion  string // e.g., "8.19.15"
	ClusterName    string
	Environment    string // e.g., "on-prem", "aws", "gcp"
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// FormatPDF generates a professional PDF report and writes it to the given path.
func FormatPDF(rec *recommend.Recommendation, outputPath string, meta PDFMetadata) error {
	pageSize := "A4"
	if strings.EqualFold(meta.PageSize, "letter") {
		pageSize = "Letter"
	}
	pdf := gofpdf.New("P", "mm", pageSize, "")
	pdf.SetMargins(15, 15, 15)

	// Register UTF-8 fonts for bullet points and special characters
	pdf.AddUTF8FontFromBytes("DejaVu", "", dejaVuSansFont)
	pdf.AddUTF8FontFromBytes("DejaVu", "B", dejaVuSansBoldFont)

	// Write header and logo images to temp files for gofpdf
	headerData, err := headerImage.ReadFile("assets/aiven-header.png")
	if err != nil {
		return fmt.Errorf("reading header image: %w", err)
	}
	tmpHeader := "/tmp/aiven-header-pdf.png"
	if err := os.WriteFile(tmpHeader, headerData, 0644); err != nil {
		return fmt.Errorf("writing temp header: %w", err)
	}
	defer os.Remove(tmpHeader)

	logoData, err := logoImage.ReadFile("assets/aiven-logo.png")
	if err != nil {
		return fmt.Errorf("reading logo image: %w", err)
	}
	tmpLogo := "/tmp/aiven-logo-pdf.png"
	if err := os.WriteFile(tmpLogo, logoData, 0644); err != nil {
		return fmt.Errorf("writing temp logo: %w", err)
	}
	defer os.Remove(tmpLogo)

	// Generate QR code
	generatedAt := meta.GeneratedAt
	if generatedAt == "" {
		generatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	qrContent := fmt.Sprintf("cluster_uuid:%s|ts:%s|v:%s", meta.ClusterUUID, generatedAt, meta.ProfileVersion)
	tmpQR := "/tmp/aiven-qr-pdf.png"
	if err := qrcode.WriteFile(qrContent, qrcode.Medium, 128, tmpQR); err != nil {
		return fmt.Errorf("generating QR code: %w", err)
	}
	defer os.Remove(tmpQR)

	// Footer on every page
	pdf.AliasNbPages("{nb}")
	pdf.SetFooterFunc(func() {
		pdf.SetY(-22)
		// QR code on the left
		pdf.Image(tmpQR, 15, pdf.GetY(), 15, 15, false, "", 0, "")
		// Timestamp and URL vertically distributed next to QR
		pdf.SetX(35)
		pdf.SetFont("Helvetica", "", 9)
		pdf.SetTextColor(130, 130, 130)
		pdf.CellFormat(0, 7.5, fmt.Sprintf("Generated: %s", generatedAt), "", 1, "L", false, 0, "")
		pdf.SetX(35)
		pdf.CellFormat(0, 7.5, "https://aiven.io", "", 0, "L", false, 0, "")
		// Page number on the right
		pageWidth, _ := pdf.GetPageSize()
		_, _, marginR, _ := pdf.GetMargins()
		pdf.SetY(-15)
		pdf.SetX(pageWidth - marginR - 30)
		pdf.CellFormat(30, 7.5, fmt.Sprintf("Page %d of {nb}", pdf.PageNo()), "", 0, "R", false, 0, "")
	})

	// Page 1 — Source System Assessment
	pdf.AddPage()
	addHeader(pdf)
	pdf.Ln(8)

	addSectionTitle(pdf, "Source System Assessment")
	addBulletKeyValue(pdf, "Software", fmt.Sprintf("%s %s", capitalize(meta.Distribution), meta.SourceVersion))
	addBulletKeyValue(pdf, "Hosting", meta.SourceType)
	if meta.Environment != "" {
		addBulletKeyValue(pdf, "Environment", meta.Environment)
	}
	addBulletKeyValue(pdf, "Nodes", fmt.Sprintf("%d", rec.RoleConsolidation.SourceNodes))
	addBulletKeyValue(pdf, "Workload Pattern", rec.Constraints.WorkloadPattern)
	addBulletKeyValue(pdf, "Total Shards", fmt.Sprintf("%d", rec.Constraints.MaxShardsTotal))

	// Role consolidation
	if rec.RoleConsolidation.EliminatedNodes > 0 {
		pdf.Ln(3)
		pdf.SetFont("Helvetica", "I", 9)
		pdf.MultiCell(0, 4.5, rec.RoleConsolidation.Summary, "", "L", false)
		pdf.SetFont("Helvetica", "", 10)
	}

	pdf.Ln(4)

	// Minimum requirements
	nodeCount := rec.NodeCount
	if nodeCount == 0 {
		nodeCount = 1
	}
	addSectionTitle(pdf, "Minimum Requirements")
	nodeNote := fmt.Sprintf("%d", nodeCount)
	if rec.RoleConsolidation.EliminatedNodes > 0 {
		nodeWord := "node"
		if rec.RoleConsolidation.EliminatedNodes > 1 {
			nodeWord = "nodes"
		}
		nodeNote = fmt.Sprintf("%d  (%d %s eliminated with %s role)", nodeCount, rec.RoleConsolidation.EliminatedNodes, nodeWord, strings.Join(rec.RoleConsolidation.EliminatedRoles, ", "))
	}
	addBulletKeyValue(pdf, "Nodes", nodeNote)
	addBulletKeyValue(pdf, "Total RAM", fmt.Sprintf("%.0f GB", math.Ceil(rec.Constraints.MinHeapGB*2)))
	addBulletKeyValue(pdf, "Total Disk", fmt.Sprintf("%.0f GB", math.Ceil(rec.Constraints.MinDiskGB)))
	addBulletKeyValue(pdf, "Total CPU Cores", fmt.Sprintf("%d", rec.Constraints.MinCPUCores))

	pdf.Ln(6)

	// Migration notes
	if len(rec.Incompatibilities) > 0 {
		addSectionTitle(pdf, "Migration Notes")

		for _, inc := range rec.Incompatibilities {
			if inc.Category == "lifecycle" && strings.Contains(inc.Detail, "ILM") {
				addILMConversionSection(pdf, rec)
			} else {
				addMigrationNote(pdf, 0, inc)
			}
		}
		pdf.Ln(4)
	}

	// Candidate plans table — new page if not enough room
	_, pageHeight := pdf.GetPageSize()
	_, _, _, marginBottom := pdf.GetMargins()
	if pdf.GetY() > pageHeight-marginBottom-80 {
		pdf.AddPage()
		addHeader(pdf)
		pdf.Ln(8)
	}

	addSectionTitle(pdf, "Candidate Plans")
	addCandidateTable(pdf, rec.Candidates)

	// Custom plan link
	for _, c := range rec.Candidates {
		if c.Plan == "custom" {
			pdf.Ln(2)
			pdf.SetFont("DejaVu", "", 8)
			pdf.SetTextColor(0, 102, 204)
			pdf.CellFormat(0, 5, "https://aiven.io/docs/platform/howto/custom-plans", "", 1, "L", false, 0, "")
			pdf.SetTextColor(30, 30, 30)
			break
		}
	}

	pdf.Ln(6)



	// Write PDF
	if err := pdf.OutputFileAndClose(outputPath); err != nil {
		return fmt.Errorf("writing PDF: %w", err)
	}

	return nil
}

func addHeader(pdf *gofpdf.Fpdf) {
	pageWidth, _ := pdf.GetPageSize()
	marginL, _, marginR, _ := pdf.GetMargins()
	contentWidth := pageWidth - marginL - marginR
	bannerY := 10.0

	// Use header image (crab on dark background)
	pdf.Image("/tmp/aiven-header-pdf.png", marginL, bannerY, contentWidth, 0, false, "", 0, "")

	// Calculate banner height from image aspect ratio (2000x154)
	bannerHeight := contentWidth * 154.0 / 2000.0

	// Title text right-aligned, vertically centered in banner
	pdf.SetY(bannerY + (bannerHeight-5.5)/2 + 0.5)
	pdf.SetFont("Helvetica", "B", 15)
	pdf.SetTextColor(255, 255, 255)
	pdf.CellFormat(contentWidth-5, 5.5, "Aiven for OpenSearch - Migration Recommendation", "", 1, "R", false, 0, "")

	// Move below header
	pdf.SetTextColor(30, 30, 30)
	pdf.SetY(bannerY + bannerHeight + 5)
}

func addTitle(pdf *gofpdf.Fpdf, text string) {
	pdf.SetFont("Helvetica", "B", 18)
	pdf.SetTextColor(30, 30, 30)
	pdf.CellFormat(0, 10, text, "", 1, "L", false, 0, "")
	pdf.Ln(2)
}

func addSubtitle(pdf *gofpdf.Fpdf, text string) {
	pdf.SetFont("Helvetica", "", 12)
	pdf.SetTextColor(100, 100, 100)
	pdf.CellFormat(0, 7, text, "", 1, "L", false, 0, "")
}

func addSectionTitle(pdf *gofpdf.Fpdf, text string) {
	pdf.SetFont("Helvetica", "B", 13)
	pdf.SetTextColor(30, 30, 30)
	pdf.CellFormat(0, 8, text, "", 1, "L", false, 0, "")
	pdf.SetDrawColor(200, 200, 200)
	pdf.Line(pdf.GetX(), pdf.GetY(), pdf.GetX()+180, pdf.GetY())
	pdf.Ln(4)
}

func addKeyValue(pdf *gofpdf.Fpdf, key, value string) {
	pdf.SetFont("Helvetica", "B", 10)
	pdf.SetTextColor(60, 60, 60)
	pdf.CellFormat(55, 6, key+":", "", 0, "L", false, 0, "")
	pdf.SetFont("Helvetica", "", 10)
	pdf.SetTextColor(30, 30, 30)
	pdf.CellFormat(0, 6, value, "", 1, "L", false, 0, "")
}

func addBulletKeyValue(pdf *gofpdf.Fpdf, key, value string) {
	marginL, _, _, _ := pdf.GetMargins()
	pdf.SetX(marginL)
	pdf.SetFont("DejaVu", "", 10)
	pdf.SetTextColor(50, 50, 50)
	pdf.CellFormat(5, 6, "\u2022", "", 0, "L", false, 0, "")
	pdf.SetFont("Helvetica", "B", 10)
	pdf.SetTextColor(60, 60, 60)
	pdf.CellFormat(50, 6, key+":", "", 0, "L", false, 0, "")
	pdf.SetFont("Helvetica", "", 10)
	pdf.SetTextColor(30, 30, 30)
	pdf.CellFormat(0, 6, value, "", 1, "L", false, 0, "")
}

func addKeyValueRight(pdf *gofpdf.Fpdf, key, value string) {
	pdf.SetFont("Helvetica", "B", 10)
	pdf.SetTextColor(60, 60, 60)
	pdf.CellFormat(55, 6, key+":", "", 0, "L", false, 0, "")
	pdf.SetFont("Courier", "", 10)
	pdf.SetTextColor(30, 30, 30)
	pdf.CellFormat(40, 6, value, "", 1, "R", false, 0, "")
}

func addBulletPoint(pdf *gofpdf.Fpdf, text string) {
	pdf.SetFont("Helvetica", "", 10)
	pdf.SetTextColor(50, 50, 50)
	pdf.CellFormat(5, 6, "", "", 0, "", false, 0, "")
	pdf.CellFormat(0, 6, "- "+text, "", 1, "L", false, 0, "")
}

func addILMConversionSection(pdf *gofpdf.Fpdf, rec *recommend.Recommendation) {
	if rec.ILMConversion == nil {
		return
	}
	if rec.ILMConversion.TotalPolicies == 0 {
		addMigrationNote(pdf, 0, recommend.Incompatibility{
			Category: "lifecycle",
			Detail:   fmt.Sprintf("All %d ILM policies are Elastic built-ins not used by any user index; no conversion to ISM needed.", rec.ILMConversion.BuiltInExcluded),
		})
		return
	}

	marginL, _, _, _ := pdf.GetMargins()
	contentIndent := marginL + 7

	// Bullet + title
	pdf.SetX(marginL)
	pdf.SetFont("DejaVu", "", 10)
	pdf.SetTextColor(50, 50, 50)
	pdf.CellFormat(7, 5, "\u2022", "", 0, "L", false, 0, "")
	pdf.SetFont("DejaVu", "B", 10)
	pdf.CellFormat(0, 5, "Your Elasticsearch ILM policies require conversion to OpenSearch ISM policies.", "", 1, "L", false, 0, "")
	pdf.Ln(3)

	// Table indented
	colWidths := []float64{38, 38, 38, 38}
	headers := []string{"Direct", "Partial", "Manual", "Unsupported"}

	// Header row
	pdf.SetX(contentIndent)
	pdf.SetFont("Helvetica", "B", 9)
	pdf.SetFillColor(240, 240, 240)
	pdf.SetTextColor(30, 30, 30)
	for i, h := range headers {
		pdf.CellFormat(colWidths[i], 7, h, "1", 0, "C", true, 0, "")
	}
	pdf.Ln(-1)

	// Data row
	pdf.SetX(contentIndent)
	pdf.SetFont("Helvetica", "", 9)
	pdf.SetFillColor(255, 255, 255)
	values := []int{
		rec.ILMConversion.Supported,
		rec.ILMConversion.Partial,
		rec.ILMConversion.Manual,
		rec.ILMConversion.Unsupported,
	}
	for i, v := range values {
		pdf.CellFormat(colWidths[i], 7, fmt.Sprintf("%d", v), "1", 0, "C", false, 0, "")
	}
	pdf.Ln(-1)

	// Usage and built-in exclusions
	pdf.Ln(2)
	pdf.SetX(contentIndent)
	pdf.SetFont("DejaVu", "", 8)
	pdf.SetTextColor(80, 80, 80)
	note := fmt.Sprintf("%d of %d policies are attached to indices.", rec.ILMConversion.InUse, rec.ILMConversion.TotalPolicies)
	if rec.ILMConversion.BuiltInExcluded > 0 {
		note += fmt.Sprintf(" %d Elastic built-in policies not used by any user index are excluded.", rec.ILMConversion.BuiltInExcluded)
	}
	pdf.CellFormat(0, 5, note, "", 1, "L", false, 0, "")

	// Link indented
	pdf.Ln(3)
	pdf.SetX(contentIndent)
	pdf.SetFont("DejaVu", "", 8)
	pdf.SetTextColor(0, 102, 204)
	pdf.CellFormat(0, 5, "https://aiven.io/docs/products/opensearch/howto/migrate-ilm-to-ism", "", 1, "L", false, 0, "")
	pdf.SetTextColor(30, 30, 30)
	pdf.Ln(3)
}

func addMigrationNote(pdf *gofpdf.Fpdf, num int, inc recommend.Incompatibility) {
	marginL, _, _, _ := pdf.GetMargins()
	bulletIndent := marginL
	contentIndent := marginL + 7

	// Bullet
	pdf.SetX(bulletIndent)
	pdf.SetFont("DejaVu", "", 10)
	pdf.SetTextColor(50, 50, 50)
	pdf.CellFormat(7, 5, "\u2022", "", 0, "L", false, 0, "")

	// Title in bold, wrapped
	pdf.SetFont("DejaVu", "B", 10)
	pdf.MultiCell(0, 5, inc.Detail, "", "L", false)

	// Explanation indented under bullet
	explanation, link := getMigrationGuidance(inc)
	if inc.Link != "" {
		link = inc.Link
	}
	if explanation != "" {
		pdf.SetFont("DejaVu", "", 9)
		pdf.SetTextColor(80, 80, 80)
		pdf.SetX(contentIndent)
		pdf.MultiCell(0, 4.5, explanation, "", "L", false)
	}
	if link != "" {
		pdf.Ln(2)
		pdf.SetFont("DejaVu", "", 8)
		pdf.SetTextColor(0, 102, 204)
		pdf.SetX(contentIndent)
		pdf.CellFormat(0, 5, link, "", 1, "L", false, 0, "")
	}
	pdf.SetTextColor(30, 30, 30)
	pdf.Ln(3)
}

func getMigrationGuidance(inc recommend.Incompatibility) (explanation, link string) {
	switch inc.Category {
	case "node_roles":
		link = "https://aiven.io/docs/products/opensearch/concepts/dedicated-node-roles"
	case "nodes":
		if strings.Contains(inc.Detail, "ML") {
			explanation = "Dedicated ML nodes are not supported. ML workloads run on all data nodes in Aiven for OpenSearch."
			link = "https://aiven.io/docs/products/opensearch/concepts/dedicated-node-roles"
		} else if strings.Contains(inc.Detail, "frozen") {
			explanation = "Data in frozen storage will need to be fully materialized on disk or archived."
		}
	case "lifecycle":
		// No additional explanation or link for now
	case "plugins":
		explanation = "This plugin is not available in OpenSearch. Review whether equivalent functionality exists natively or via an alternative plugin."
		link = "https://aiven.io/docs/products/opensearch/reference/plugins"
	case "deployment":
		link = "https://aiven.io/docs/platform/concepts/byoc"
	case "deprecation":
		explanation = "This issue must be resolved before migration. It will not resolve automatically during upgrade."
	}
	return
}

func addWrappedText(pdf *gofpdf.Fpdf, text string) {
	pdf.SetFont("Helvetica", "", 10)
	pdf.SetTextColor(50, 50, 50)
	pdf.MultiCell(0, 5, text, "", "L", false)
	pdf.Ln(2)
}

func addCandidateTable(pdf *gofpdf.Fpdf, candidates []recommend.Candidate) {
	// Header
	pdf.SetFont("Helvetica", "B", 9)
	pdf.SetFillColor(240, 240, 240)
	pdf.SetTextColor(30, 30, 30)

	colWidths := []float64{28, 14, 32, 18, 22, 66}
	colAligns := []string{"L", "C", "C", "R", "R", "L"}
	headers := []string{"Plan", "Nodes", "RAM/Node", "Disk/Node", "Cost/Month", "Notes"}

	for i, h := range headers {
		pdf.CellFormat(colWidths[i], 7, h, "1", 0, "C", true, 0, "")
	}
	pdf.Ln(-1)

	// Rows
	pdf.SetFont("Helvetica", "", 9)
	pdf.SetFillColor(255, 255, 255)

	for i, c := range candidates {
		diskInfo := fmt.Sprintf("%.0f GB", c.TotalDiskGB)
		notes := ""
		costStr := fmt.Sprintf("$ %d  ", int(c.MonthlyCostUSD+0.5))

		if c.Plan == "custom" {
			notes = c.Reason
			costStr = " TBD  "
		} else if i == 0 {
			notes = c.Reason
		} else if c.Tier == "premium" {
			notes = "6-node HA, 30-day backup retention"
		} else if c.AdditionalDiskGB > 0 {
			notes = fmt.Sprintf("+%.0fGB additional disk", c.AdditionalDiskGB)
		} else if c.DiskGB > candidates[0].DiskGB*1.5 && c.HeapGB > candidates[0].HeapGB*1.5 {
			notes = "More disk and RAM headroom"
		} else if c.DiskGB > candidates[0].DiskGB*1.5 {
			notes = "More disk headroom"
		} else if c.HeapGB > candidates[0].HeapGB*1.5 {
			notes = "More RAM headroom"
		} else {
			notes = "Alternative"
		}

		row := []string{
			c.Plan,
			fmt.Sprintf("%d", c.NodeCount),
			fmt.Sprintf("%.0f GB", c.HeapGB*2),
			diskInfo,
			costStr,
			notes,
		}

		// Calculate row height based on Notes column wrapping
		notesIdx := len(row) - 1
		notesLines := pdf.SplitText(row[notesIdx], colWidths[notesIdx]-2)
		lineHeight := 5.0
		rowHeight := 6.0
		if len(notesLines) > 1 {
			rowHeight = lineHeight*float64(len(notesLines)) + 1.5
		}

		x := pdf.GetX()
		y := pdf.GetY()

		// Draw all cells with uniform row height, top-aligned
		for j, cell := range row {
			pdf.SetXY(x, y)
			// Draw cell border
			pdf.CellFormat(colWidths[j], rowHeight, "", "1", 0, "", false, 0, "")
			// Draw text top-aligned within the cell
			pdf.SetXY(x, y+1)
			if j == notesIdx && len(notesLines) > 1 {
				pdf.MultiCell(colWidths[j], lineHeight, cell, "", colAligns[j], false)
			} else {
				pdf.CellFormat(colWidths[j], lineHeight, cell, "", 0, colAligns[j], false, 0, "")
			}
			x += colWidths[j]
		}

		pdf.SetXY(15, y+rowHeight)
	}
}
