package com.taca.order.fulfillment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.Test;

class OrderExportServiceTest {
    @Test
    void csvEscapesQuotesAndBlocksSpreadsheetFormula() {
        byte[] bytes = OrderExportService.csv(List.of(List.of("=1+1", "CONFIRMED", "COD", "PAID", "A,\"B",
                "100", "0", "0", "0", "100", "2026-01-01T00:00:00Z")));
        String csv = new String(bytes, StandardCharsets.UTF_8);
        assertTrue(csv.startsWith("\uFEFForder_number,status"));
        assertTrue(csv.contains("\"'=1+1\""));
        assertTrue(csv.contains("\"A,\"\"B\""));
    }

    @Test
    void xlsxContainsWorkbookAndEscapedCell() throws Exception {
        byte[] bytes = OrderExportService.xlsx(List.of(List.of("O<&", "CONFIRMED", "COD", "PAID", "A***",
                "100", "0", "0", "0", "100", "2026-01-01T00:00:00Z")));
        String sheet = null;
        try (ZipInputStream zip = new ZipInputStream(new ByteArrayInputStream(bytes))) {
            java.util.zip.ZipEntry entry;
            while ((entry = zip.getNextEntry()) != null)
                if (entry.getName().equals("xl/worksheets/sheet1.xml")) sheet = new String(zip.readAllBytes(), StandardCharsets.UTF_8);
        }
        assertTrue(sheet != null && sheet.contains("O&lt;&amp;"));
        assertEquals(2, sheet.split("<row r=", -1).length - 1);
    }
}
