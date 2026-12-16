CREATE TABLE core_plugin_dependencies (
    plugin VARCHAR(191) NOT NULL,
    dependency VARCHAR(191) NOT NULL,
    PRIMARY KEY (plugin, dependency)
);
