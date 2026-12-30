package io.fuseflow.api.controller;

import io.fuseflow.api.commands.NamespaceCommands;
import io.fuseflow.api.service.NamespaceService;
import io.fuseflow.persistence.spi.model.Namespace;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Namespace admin REST API. gRPC OperatorService namespace calls use the same service.
 */
@RestController
@RequestMapping("/v1/admin/namespaces")
public class NamespaceController {

    private final NamespaceService namespaceService;

    public NamespaceController(NamespaceService namespaceService) {
        this.namespaceService = namespaceService;
    }

    @PostMapping
    public ResponseEntity<Namespace> create(@RequestBody CreateNamespaceRequest request) {
        Namespace namespace =
                namespaceService.create(
                        request == null
                                ? null
                                : new NamespaceCommands.Create(
                                        request.name(),
                                        request.description(),
                                        request.ownerEmail(),
                                        request.retentionDays(),
                                        request.apiRateLimitRps(),
                                        request.taskQueueRateLimitOps(),
                                        request.historyArchival(),
                                        request.visibilityArchival(),
                                        request.archivalUri()));
        return ResponseEntity.status(HttpStatus.CREATED).body(namespace);
    }

    @GetMapping
    public List<Namespace> list() {
        return namespaceService.list();
    }

    @GetMapping("/{ns}")
    public Namespace describe(@PathVariable("ns") String ns) {
        return namespaceService.get(ns);
    }

    @PatchMapping("/{ns}")
    public Namespace update(
            @PathVariable("ns") String ns, @RequestBody UpdateNamespaceRequest request) {
        return namespaceService.update(
                ns,
                request == null
                        ? null
                        : new NamespaceCommands.Update(
                                request.description(),
                                request.ownerEmail(),
                                request.retentionDays(),
                                request.apiRateLimitRps(),
                                request.taskQueueRateLimitOps(),
                                request.historyArchival(),
                                request.visibilityArchival(),
                                request.archivalUri()));
    }

    @PostMapping("/{ns}/deprecate")
    public Namespace deprecate(@PathVariable("ns") String ns) {
        return namespaceService.deprecate(ns);
    }

    @DeleteMapping("/{ns}")
    public ResponseEntity<Void> delete(
            @PathVariable("ns") String ns,
            @RequestParam(value = "force", required = false, defaultValue = "false") boolean force) {
        namespaceService.delete(ns, force);
        return ResponseEntity.noContent().build();
    }

    public record CreateNamespaceRequest(
            String name,
            String description,
            String ownerEmail,
            Integer retentionDays,
            Integer apiRateLimitRps,
            Integer taskQueueRateLimitOps,
            Boolean historyArchival,
            Boolean visibilityArchival,
            String archivalUri) {
    }

    public record UpdateNamespaceRequest(
            String description,
            String ownerEmail,
            Integer retentionDays,
            Integer apiRateLimitRps,
            Integer taskQueueRateLimitOps,
            Boolean historyArchival,
            Boolean visibilityArchival,
            String archivalUri) {
    }
}
