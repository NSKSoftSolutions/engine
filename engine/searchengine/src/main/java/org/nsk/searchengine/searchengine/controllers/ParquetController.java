package org.nsk.searchengine.searchengine.controllers;


import org.nsk.searchengine.searchengine.services.ParquetTransferService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/parquet")
public class ParquetController {

    @Autowired
    private final ParquetTransferService transferService;

    public ParquetController(ParquetTransferService transferService) {
        this.transferService = transferService;
    }

    /**
     * POST /api/parquet/export?schema=retail&table=employee&outDir=/tmp/retail_employee
     * schema == MySQL database name (e.g., retail)
     */
    @PostMapping(value = "/export", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> export(
            @RequestParam String schema,
            @RequestParam String table,
            @RequestParam(required = false) String outDir) {
        return transferService.exportToParquet(schema, table, outDir);
    }

    /**
     * GET /api/parquet/preview?path=/tmp/retail_employee&limit=20
     */
    @GetMapping(value = "/preview", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<String> preview(
            @RequestParam("path") String parquetPath,
            @RequestParam(value = "limit", defaultValue = "20") int limit) {
        return transferService.readParquetPreview(parquetPath, limit);
    }
}
