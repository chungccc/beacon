include $(TOPDIR)/rules.mk

PKG_NAME:=luci-app-beacon
PKG_VERSION:=0.8.64
PKG_RELEASE:=1
PKG_LICENSE:=MIT
PKG_MAINTAINER:=chungccc

LUCI_TITLE:=LuCI support for Beacon
LUCI_DEPENDS:=+python3 +python3-sqlite3
LUCI_PKGARCH:=all

include $(TOPDIR)/feeds/luci/luci.mk

# 程序文件单一来源：构建时从仓库 app/ 复制，不在本目录维护第二份
define Build/Prepare
	mkdir -p $(PKG_BUILD_DIR)/app
	cp $(CURDIR)/../app/beacon.py $(CURDIR)/../app/index.html $(CURDIR)/../app/world.js \
	   $(CURDIR)/../app/icon-180.png $(CURDIR)/../app/icon-192.png $(CURDIR)/../app/icon-512.png \
	   $(PKG_BUILD_DIR)/app/
endef

define Package/luci-app-beacon/install
	$(INSTALL_DIR) $(1)/usr/share/beacon
	$(INSTALL_DATA) $(PKG_BUILD_DIR)/app/* $(1)/usr/share/beacon/
	$(INSTALL_DIR) $(1)/etc/beacon/data
endef

define Package/luci-app-beacon/conffiles
/etc/config/beacon
endef

# call BuildPackage - OpenWrt buildroot signature
$(eval $(call BuildPackage,luci-app-beacon))
