CREATE TABLE IF NOT EXISTS `tbl_facturas` (
	`id_factura` INT(10) NOT NULL AUTO_INCREMENT,
	`no_fac` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_ped` DECIMAL(10,0) NULL DEFAULT NULL,
	`cve_cte` DECIMAL(5,0) NULL DEFAULT NULL,
	`cve_age` DECIMAL(5,0) NULL DEFAULT NULL,
	`falta_fac` DATETIME NULL DEFAULT NULL,
	`status_fac` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`subt_fac` DECIMAL(20,6) NULL DEFAULT NULL,
	`descuento` DECIMAL(20,6) NULL DEFAULT NULL,
	`total_fac` DECIMAL(20,2) NULL DEFAULT NULL,
	`saldo_fac` DECIMAL(20,2) NULL DEFAULT NULL,
	`f_pago` DATETIME NULL DEFAULT NULL,
	`observa` TEXT NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`lugar` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`cve_factu` VARCHAR(3) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`cve_mon` DECIMAL(10,0) NULL DEFAULT NULL,
	`cve_suc` VARCHAR(3) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`mes` VARCHAR(2) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`año` VARCHAR(4) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`hora_fac` VARCHAR(8) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`ped_int` VARCHAR(18) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`f_insert` DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP),
	`f_update` DATETIME NULL DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,
	`row_hash` CHAR(64) NULL DEFAULT NULL COMMENT 'sha256 ["no_fac","cve_cte","cve_age", "status_fac","subt_fac","descuento", "total_fac","saldo_fac","mes","año","hora_fac"]' COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_factura`),
	KEY `idx_tbl_facturas_row_hash` (`row_hash`)

) ENGINE = InnoDB 
COLLATE=latin1_spanish_ci
COMMENT = 'Transacción de facturas extraídas de FACTURAC.DBF'; 

CREATE TABLE IF NOT EXISTS `tbl_facturas_det` (
	`id_factura_det` INT(10) NOT NULL AUTO_INCREMENT,
	`no_fac` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_ped` DECIMAL(10,0) NULL DEFAULT NULL,
	`cse_prod` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`cve_prod` VARCHAR(20) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`cant_prod` DECIMAL(20,8) NULL DEFAULT NULL,
	`valor_prod` DECIMAL(20,8) NULL DEFAULT NULL,
	`cant_surt` DECIMAL(20,8) NULL DEFAULT NULL,
	`cost_prom` DECIMAL(20,8) NULL DEFAULT NULL,
	`desc_prod` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`subt_prod` DECIMAL(20,6) NULL DEFAULT NULL,
	`iva_prod` DECIMAL(7,2) NULL DEFAULT NULL,
	`cve_factu` VARCHAR(3) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`factor` DECIMAL(12,6) NULL DEFAULT NULL,
	`unidad` VARCHAR(10) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`cve_suc` VARCHAR(3) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`lote` VARCHAR(50) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`part_fac` DECIMAL(6,0) NULL DEFAULT NULL,
	`numpedrem` VARCHAR(18) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`f_insert` DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP),
	`f_update` DATETIME NULL DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,
	`row_hash` CHAR(64) NULL DEFAULT NULL COMMENT ' sha256 ["no_fac", "cse_prod", "cve_prod", "cant_surt", "part_fac"] ' COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_factura_det`),
	KEY `idx_tbl_facturas_det_row_hash` (`row_hash`)
) ENGINE = InnoDB  COMMENT = 'Transacción de detalles de facturas extraídas de FACTURAD.DBF'; 

CREATE TABLE IF NOT EXISTS `tbl_sync_log` (
	`id_sync` INT NOT NULL AUTO_INCREMENT,
	`dbf_name` VARCHAR(50) NOT NULL COMMENT 'Nombre del DBF ',
	`sync_time` DATETIME NOT NULL COMMENT 'Fecha y hora de la sincronización',
	`rows_processed` INT NOT NULL COMMENT 'Total filas leídas del DBF',
	`rows_upserted` INT NOT NULL COMMENT 'Filas realmente insertadas / actualizadas.',
	`time_elapsed` INT NOT NULL COMMENT 'Duracion del proceso',
	`chunk_size` INT NOT NULL COMMENT 'Chunk size',
	`mem_used_mb` DOUBLE NOT NULL COMMENT 'Memoria (MB) consumida durante la operación',
	PRIMARY KEY (`id_sync`),
	KEY `idx_sync_dbf_time` (`dbf_name`, `sync_time`)
) ENGINE = InnoDB  COMMENT = 'Histórico de cada ejecución de sincronización';

CREATE TABLE IF NOT EXISTS `tbl_creditos` (
		`id_credito` INT(10) NOT NULL AUTO_INCREMENT,
	`cve_dda` VARCHAR(1) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_nota` VARCHAR(50) NOT NULL COLLATE 'latin1_spanish_ci',
	`tip_not` VARCHAR(20) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`fecha` DATETIME NULL DEFAULT NULL,
	`desc_nota` TEXT NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_fac` VARCHAR(50) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_cliente` INT(10) NULL DEFAULT NULL,
	`no_agente` INT(10) NULL DEFAULT NULL,
	`no_estado` VARCHAR(20) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`tot_imp` DECIMAL(20,6) NULL DEFAULT '0.000000',
	`subtotal` DECIMAL(20,2) NULL DEFAULT '0.00',
	`desc_not` DECIMAL(12,2) NULL DEFAULT '0.00',
	`tot_nota` DECIMAL(18,2) NULL DEFAULT '0.00',
	`saldo` DECIMAL(20,2) NULL DEFAULT '0.00',
	`cve_ncre` VARCHAR(50) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`no_ped` VARCHAR(50) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`suc_ped` VARCHAR(50) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`mes` VARCHAR(12) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`año` VARCHAR(12) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`lugar` VARCHAR(100) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`f_insert` DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP),
	`f_update` DATETIME NULL DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,
	`row_hash` CHAR(64) NULL DEFAULT NULL COMMENT 'sha256 ["cve_dda", "no_nota", "tip_not", "fecha", "no_cliente", "no_agente", "no_estado", "mes"]' COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_credito`),
	KEY `idx_tbl_creditos_row_hash` (`row_hash`)
) ENGINE = InnoDB 
COLLATE=latin1_spanish_ci
COMMENT = 'Transacción de créditos extraída de CREDITOS.DBF'; 

CREATE TABLE IF NOT EXISTS `tbl_sync_log` (
	`id_sync` INT NOT NULL AUTO_INCREMENT,
	`dbf_name` VARCHAR(50) NOT NULL COMMENT 'Nombre del DBF ',
	`sync_time` DATETIME NOT NULL COMMENT 'Fecha y hora de la sincronización',
	`rows_processed` INT NOT NULL COMMENT 'Total filas leídas del DBF',
	`rows_inserted` INT NOT NULL COMMENT 'Filas realmente insertadas',
	`time_elapsed` INT NOT NULL COMMENT 'Duracion del proceso',
	`chunk_size` INT NOT NULL COMMENT 'Chunk size',
	`mem_used_mb` DOUBLE NOT NULL COMMENT 'Memoria (MB) consumida durante la operación',
	PRIMARY KEY (`id_sync`),
	KEY `idx_sync_dbf_time` (`dbf_name`, `sync_time`)
) ENGINE = InnoDB 
COLLATE=latin1_spanish_ci
COMMENT = 'Histórico de cada ejecución de sincronización';


-- CAT CLIENTES
CREATE TABLE IF NOT EXISTS `cat_clientes` (
  `id_cliente` INT        NOT NULL AUTO_INCREMENT,
  `cve_cte`    INT        NOT NULL,
  `nom_cte`    VARCHAR(255) NULL COLLATE latin1_spanish_ci,
  `cve_can`    INT        NULL,
  `cve_age`    INT        NULL,
  `sell_out`   TINYINT(1) NOT NULL DEFAULT 0 COMMENT '0 = no, 1 = si',
  `f_insert`    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `f_update`    DATETIME       NULL ON UPDATE CURRENT_TIMESTAMP,
  `row_hash`   CHAR(64)   NULL COMMENT 'sha256 de columnas clave',
  PRIMARY KEY (`id_cliente`),
  UNIQUE KEY `idx_cat_clientes_cve_cte` (`cve_cte`),
  KEY        `idx_cat_clientes_row_hash` (`row_hash`)
) ENGINE=INNODB
COLLATE=latin1_spanish_ci
COMMENT='Catalogo de clientes';


CREATE TABLE IF NOT EXISTS `cat_clientes` (
	`id_cliente` INT(10) NOT NULL AUTO_INCREMENT COMMENT 'serie',
	`int_cve_cte` INT(10) NULL DEFAULT NULL,
	`txt_nom_cte` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`int_cve_can` INT(10) NULL DEFAULT NULL,
	`txt_nom_can` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`int_cve_age` INT(10) NULL DEFAULT NULL,
	`txt_nom_age` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`b_sell_out` TINYINT(1) NULL DEFAULT NULL,
	PRIMARY KEY (`id_cliente`) USING BTREE,
	UNIQUE INDEX `idx_cat_clientes_int_cve_cte` (`int_cve_cte`) USING BTREE
)
COMMENT='Tabla cat_clientes'
COLLATE='latin1_spanish_ci'
ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `cat_comercial` (
	`id_comercial` INT(10) NOT NULL AUTO_INCREMENT COMMENT 'serie',
	`int_cve_cte` INT(10) NULL DEFAULT NULL,
	`txt_cod_barras` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`f_fecha_alta` DATE NOT NULL,
	`txt_estatus` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`f_fecha_baja` DATE NULL DEFAULT NULL,
	`int_año_lanza` INT(10) NULL DEFAULT NULL,
	PRIMARY KEY (`id_comercial`) USING BTREE
)
COMMENT='Tabla cat_comercial'
COLLATE='latin1_spanish_ci'
ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `cat_directorio` (
	`id_directorio` INT(10) NOT NULL AUTO_INCREMENT COMMENT 'serie',
	`int_cve_cte` INT(10) NULL DEFAULT NULL,
	`txt_cve_tienda` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_nom_tienda` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_formato` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_ciudad` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_estado` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_directorio`) USING BTREE
)
COMMENT='Tabla cat_directorio'
COLLATE= latin1_spanish_ci
ENGINE=INNODB;

-- CAT KAM
CREATE TABLE IF NOT EXISTS `cat_kam` (
  `id_agente` INT NOT NULL AUTO_INCREMENT,
  `cve_age`   INT NOT NULL,
  `nom_age`   VARCHAR(255) NULL COLLATE latin1_spanish_ci,
  `f_insert`  DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `f_update`  DATETIME     NULL ON UPDATE CURRENT_TIMESTAMP,
  `row_hash`  CHAR(64)     NULL COMMENT 'sha256 de columnas clave',
  PRIMARY KEY (`id_agente`),
  UNIQUE KEY `idx_cat_kam_cve_age` (`cve_age`),
  KEY        `idx_cat_kam_row_hash` (`row_hash`)
) ENGINE=InnoDB
COLLATE=latin1_spanish_ci
COMMENT='Catalogo de KAM (agentes)';

CREATE TABLE IF NOT EXISTS `cat_marketing` (
	`id_marketing` INT(10) NOT NULL AUTO_INCREMENT COMMENT 'serie',
	`txt_cod_barras` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_marca` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_categoria` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_estrategia` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_clasificacion` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_especialidad` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_marketing`) USING BTREE
)
COMMENT='Tabla cat_marketing' 
COLLATE=latin1_spanish_ci
ENGINE=INNODB;

-- CAT PRODUCTOS
CREATE TABLE IF NOT EXISTS `cat_productos` (
  `id_producto` INT NOT NULL AUTO_INCREMENT,
  `cse_prod`    VARCHAR(10)    NULL,
  `cve_prod`    VARCHAR(20)    NOT NULL,
  `nom_prod`    VARCHAR(255)   NULL COLLATE latin1_spanish_ci,
  `desc_prod`   TEXT           NULL COLLATE latin1_spanish_ci,
  `uni_med`     VARCHAR(50)    NULL COLLATE latin1_spanish_ci,
  `dato_1`      VARCHAR(100)   NULL COLLATE latin1_spanish_ci,
  `dato_2`      VARCHAR(100)   NULL COLLATE latin1_spanish_ci,
  `dato_3`      VARCHAR(100)   NULL COLLATE latin1_spanish_ci,
  `dato_4`      VARCHAR(100)   NULL COLLATE latin1_spanish_ci,
  `año_lanza`   YEAR           NULL,
  `año_baja`    YEAR           NULL,
  `f_insert`    DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `f_update`    DATETIME       NULL ON UPDATE CURRENT_TIMESTAMP,
  `row_hash`    CHAR(64)       NULL COMMENT 'sha256 de columnas clave',
  PRIMARY KEY (`id_producto`),
  UNIQUE KEY `idx_cat_productos_cve_prod` (`cve_prod`),
  KEY        `idx_cat_productos_row_hash` (`row_hash`)
) ENGINE=InnoDB
COLLATE=latin1_spanish_ci
COMMENT='Catalogo de productos';

CREATE TABLE IF NOT EXISTS `cat_rutero` (
	`id_rutero` INT(10) NOT NULL AUTO_INCREMENT COMMENT 'serie',
	`int_cve_cte` INT(10) NULL DEFAULT NULL,
	`int_cve_tienda` INT(10) NULL DEFAULT NULL,
	`txt_nom_tienda` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_supervisora` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_promotora` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	`txt_zona` VARCHAR(255) NULL DEFAULT NULL COLLATE 'latin1_spanish_ci',
	PRIMARY KEY (`id_rutero`) USING BTREE
)
COMMENT='Tabla cat_rutero'
COLLATE='latin1_spanish_ci'
ENGINE=INNODB;
