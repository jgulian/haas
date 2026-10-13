// What the docs pages and diagram.html share when they draw a diagram, published as
// diagram.js.

// Draws a background behind every label of the diagram in `container`, so lifelines and the
// edges of loop and opt boxes that pass behind a label stop at its edges instead of crossing
// its words. Each page gives `.label-background` its own background colour.
export function backLabels(container) {
  for (const label of container.querySelectorAll(
    "text.messageText, text.loopText, text.labelText, text.noteText",
  )) {
    const box = label.getBBox();
    const background = document.createElementNS("http://www.w3.org/2000/svg", "rect");
    background.setAttribute("class", "label-background");
    background.setAttribute("x", box.x - 4);
    background.setAttribute("y", box.y - 1);
    background.setAttribute("width", box.width + 8);
    background.setAttribute("height", box.height + 2);
    label.before(background);
  }
}
