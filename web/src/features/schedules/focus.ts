/**
 * Move focus to the first control marked invalid. Call after React has
 * committed the error state (hence the animation frame).
 */
export function focusFirstInvalid(): void {
  window.requestAnimationFrame(() => {
    document.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus();
  });
}
