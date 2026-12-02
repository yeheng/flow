<script setup lang="ts">
import { Ellipsis } from "@lucide/vue";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

withDefaults(defineProps<{ label?: string }>(), { label: "打开行操作" });
</script>

<template>
  <DropdownMenu>
    <DropdownMenuTrigger as-child>
      <Button variant="ghost" size="icon" type="button" class="size-8 data-[state=open]:bg-muted" :aria-label="label">
        <Ellipsis class="size-4" />
      </Button>
    </DropdownMenuTrigger>
    <DropdownMenuContent align="end" class="w-40">
      <slot />
    </DropdownMenuContent>
  </DropdownMenu>
</template>
