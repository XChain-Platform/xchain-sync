-- Copyright © 2025-2026 Dankest, LLC
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- migration-key: state-tree-nodes-drop-idx-left-hash
ALTER TABLE `state_tree_nodes` DROP INDEX IF EXISTS `idx_left_hash`;
-- migration-key: state-tree-nodes-drop-idx-right-hash
ALTER TABLE `state_tree_nodes` DROP INDEX IF EXISTS `idx_right_hash`;
