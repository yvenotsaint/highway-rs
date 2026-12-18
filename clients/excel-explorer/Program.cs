// HighwayExplorer — Windows Desktop & Always-on-Top Excel Context Window
// Lists all live Highway sources/instruments/fields from `hw-http-gateway`
// and inserts `=hwGet("PATH","KEY")` directly into the active Excel cell.

using System.Drawing;
using System.Net.Http;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Windows.Forms;

namespace HighwayExplorer;

internal static class Program
{
    [STAThread]
    private static void Main()
    {
        ApplicationConfiguration.Initialize();
        Application.Run(new ExplorerForm());
    }
}

internal sealed class ExplorerForm : Form
{
    private readonly HttpClient _http = new() { Timeout = TimeSpan.FromSeconds(3) };
    private readonly TextBox _urlBox = new() { Text = "http://127.0.0.1:7490", Width = 220 };
    private readonly TextBox _filterBox = new() { PlaceholderText = "Filter (BYBIT, OKX, BTC, CONTRIB)...", Width = 240 };
    private readonly CheckBox _topMostChk = new() { Text = "Pin beside Excel", Checked = true, AutoSize = true };
    private readonly Label _statusLbl = new() { Text = "Connecting...", AutoSize = true, ForeColor = Color.Gold };
    private readonly ListBox _instList = new() { Dock = DockStyle.Fill, BackColor = Color.FromArgb(17, 24, 39), ForeColor = Color.WhiteSmoke, Font = new Font("Consolas", 9.5f) };
    private readonly DataGridView _fieldsGrid = new()
    {
        Dock = DockStyle.Fill,
        ReadOnly = true,
        AllowUserToAddRows = false,
        RowHeadersVisible = false,
        SelectionMode = DataGridViewSelectionMode.FullRowSelect,
        AutoSizeColumnsMode = DataGridViewAutoSizeColumnsMode.Fill,
        BackgroundColor = Color.FromArgb(11, 15, 20),
        ForeColor = Color.Black,
        Font = new Font("Consolas", 9.5f),
    };
    private readonly System.Windows.Forms.Timer _timer = new() { Interval = 1500 };

    private List<JsonElement> _catalog = new();
    private string? _selectedPath;

    public ExplorerForm()
    {
        Text = "MAVR Highway Explorer (Excel Context Window)";
        Width = 980;
        Height = 620;
        TopMost = true;
        BackColor = Color.FromArgb(11, 15, 20);
        ForeColor = Color.WhiteSmoke;

        var topBar = new FlowLayoutPanel { Dock = DockStyle.Top, Height = 38, Padding = new Padding(6), BackColor = Color.FromArgb(17, 24, 39) };
        var insertBtn = new Button { Text = "Insert =hwGet() into Excel", AutoSize = true, BackColor = Color.FromArgb(217, 119, 6), ForeColor = Color.White, FlatStyle = FlatStyle.Flat };
        var copyBtn = new Button { Text = "Copy Formula", AutoSize = true, BackColor = Color.FromArgb(31, 41, 55), ForeColor = Color.White, FlatStyle = FlatStyle.Flat };
        topBar.Controls.AddRange(new Control[] { new Label { Text = "Gateway:", AutoSize = true, Padding = new Padding(0, 6, 0, 0) }, _urlBox, _filterBox, _topMostChk, insertBtn, copyBtn, _statusLbl });

        _fieldsGrid.Columns.Add("Field", "Field");
        _fieldsGrid.Columns.Add("Value", "Scaled Value");
        _fieldsGrid.Columns.Add("ExcelFormula", "Excel Formula");

        var split = new SplitContainer { Dock = DockStyle.Fill, SplitterDistance = 280 };
        split.Panel1.Controls.Add(_instList);
        split.Panel2.Controls.Add(_fieldsGrid);

        Controls.Add(split);
        Controls.Add(topBar);

        _topMostChk.CheckedChanged += (_, _) => TopMost = _topMostChk.Checked;
        _filterBox.TextChanged += (_, _) => RenderList();
        _instList.SelectedIndexChanged += (_, _) =>
        {
            _selectedPath = _instList.SelectedItem?.ToString();
            RenderSelected();
        };
        insertBtn.Click += (_, _) => InsertSelectedIntoExcel();
        copyBtn.Click += (_, _) =>
        {
            var f = SelectedFormula();
            if (!string.IsNullOrEmpty(f)) Clipboard.SetText(f);
        };
        _fieldsGrid.CellDoubleClick += (_, _) => InsertSelectedIntoExcel();

        _timer.Tick += async (_, _) => await RefreshCatalogAsync();
        Load += async (_, _) =>
        {
            await RefreshCatalogAsync();
            _timer.Start();
        };
    }

    private string? SelectedFormula()
    {
        if (_fieldsGrid.SelectedRows.Count == 0) return null;
        return _fieldsGrid.SelectedRows[0].Cells["ExcelFormula"].Value?.ToString();
    }

    private async Task RefreshCatalogAsync()
    {
        try
        {
            var baseUrl = _urlBox.Text.Trim().TrimEnd('/');
            var json = await _http.GetStringAsync($"{baseUrl}/v1/catalog");
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            var connected = root.TryGetProperty("connected", out var c) && c.GetBoolean();
            var count = root.TryGetProperty("count", out var n) ? n.GetInt32() : 0;
            _statusLbl.Text = $"{(connected ? "LIVE" : "RECONNECTING")} · {count} instruments";
            _catalog = root.GetProperty("instruments").EnumerateArray().Select(e => e.Clone()).ToList();
            RenderList();
            RenderSelected();
        }
        catch (Exception ex)
        {
            _statusLbl.Text = $"Offline: {ex.Message}";
        }
    }

    private void RenderList()
    {
        var filter = _filterBox.Text.Trim().ToUpperInvariant();
        var items = _catalog
            .Select(e => e.GetProperty("path").GetString() ?? "")
            .Where(p => string.IsNullOrEmpty(filter) || p.Contains(filter, StringComparison.OrdinalIgnoreCase))
            .ToList();
        _instList.BeginUpdate();
        _instList.Items.Clear();
        foreach (var p in items) _instList.Items.Add(p);
        if (_selectedPath != null && items.Contains(_selectedPath))
            _instList.SelectedItem = _selectedPath;
        _instList.EndUpdate();
    }

    private void RenderSelected()
    {
        if (string.IsNullOrEmpty(_selectedPath)) return;
        var match = _catalog.FirstOrDefault(e => e.GetProperty("path").GetString() == _selectedPath);
        if (match.ValueKind == JsonValueKind.Undefined) return;

        var prevKey = _fieldsGrid.SelectedRows.Count > 0 ? _fieldsGrid.SelectedRows[0].Cells["Field"].Value?.ToString() : null;
        _fieldsGrid.Rows.Clear();
        foreach (var prop in match.GetProperty("fields").EnumerateObject())
        {
            var formula = $"=hwGet(\"{_selectedPath}\", \"{prop.Name}\")";
            var idx = _fieldsGrid.Rows.Add(prop.Name, prop.Value.ToString(), formula);
            if (prop.Name == prevKey) _fieldsGrid.Rows[idx].Selected = true;
        }
    }

    private void InsertSelectedIntoExcel()
    {
        var formula = SelectedFormula();
        if (string.IsNullOrEmpty(formula)) return;
        try
        {
            // Connect to the running Microsoft Excel instance via OLE COM automation
            var excel = GetActiveExcelObject();
            if (excel is null)
            {
                Clipboard.SetText(formula);
                MessageBox.Show($"Excel is not open. Copied to clipboard:\n{formula}", "Highway Explorer");
                return;
            }
            dynamic app = excel;
            dynamic cell = app.ActiveCell;
            if (cell != null)
            {
                cell.Formula = formula;
                _statusLbl.Text = $"Inserted into {cell.Address}: {formula}";
            }
        }
        catch (Exception ex)
        {
            Clipboard.SetText(formula);
            MessageBox.Show($"Could not write to Excel ({ex.Message}). Copied to clipboard:\n{formula}", "Highway Explorer");
        }
    }

    [DllImport("oleaut32.dll", PreserveSig = false)]
    private static extern void GetActiveObject(ref Guid rclsid, IntPtr pvReserved, [MarshalAs(UnmanagedType.IUnknown)] out object ppunk);

    [DllImport("ole32.dll")]
    private static extern int CLSIDFromProgID([MarshalAs(UnmanagedType.LPWStr)] string lpszProgID, out Guid pclsid);

    private static object? GetActiveExcelObject()
    {
        if (CLSIDFromProgID("Excel.Application", out var clsid) != 0) return null;
        try
        {
            GetActiveObject(ref clsid, IntPtr.Zero, out var obj);
            return obj;
        }
        catch
        {
            return null;
        }
    }
}
