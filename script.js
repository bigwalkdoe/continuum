(function () {
  "use strict";

  document.documentElement.classList.add("js");

  var navToggle = document.querySelector(".nav-toggle");
  var siteNav = document.getElementById("site-nav");
  var navToggleLabel = navToggle && navToggle.querySelector(".nav-toggle-label");

  if (navToggle && siteNav) {
    function setNavOpen(open) {
      siteNav.classList.toggle("is-open", open);
      navToggle.setAttribute("aria-expanded", String(open));
      if (navToggleLabel) {
        navToggleLabel.textContent = open ? "Close" : "Menu";
      }
    }

    navToggle.addEventListener("click", function () {
      var isOpen = !siteNav.classList.contains("is-open");
      setNavOpen(isOpen);
    });

    siteNav.addEventListener("click", function (event) {
      if (event.target.closest("a")) {
        setNavOpen(false);
      }
    });

    document.addEventListener("click", function (event) {
      if (!siteNav.classList.contains("is-open")) {
        return;
      }
      if (siteNav.contains(event.target) || navToggle.contains(event.target)) {
        return;
      }
      setNavOpen(false);
    });

    document.addEventListener("keydown", function (event) {
      if (event.key === "Escape" && siteNav.classList.contains("is-open")) {
        setNavOpen(false);
        navToggle.focus();
      }
    });

    var mobileNavQuery = window.matchMedia("(max-width: 860px)");
    function handleMobileNavChange(event) {
      if (!event.matches) {
        setNavOpen(false);
      }
    }
    if (typeof mobileNavQuery.addEventListener === "function") {
      mobileNavQuery.addEventListener("change", handleMobileNavChange);
    } else if (typeof mobileNavQuery.addListener === "function") {
      mobileNavQuery.addListener(handleMobileNavChange);
    }
  }

  var status = document.getElementById("copy-status");
  var copyButtons = document.querySelectorAll("[data-copy-target]");

  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      return navigator.clipboard.writeText(text).then(function () {
        return true;
      }).catch(function () {
        return copyWithFallback(text);
      });
    }

    return Promise.resolve(copyWithFallback(text));
  }

  function copyWithFallback(text) {
    var textarea = document.createElement("textarea");
    textarea.value = text;
    textarea.setAttribute("readonly", "");
    textarea.style.position = "fixed";
    textarea.style.top = "-1000px";
    document.body.appendChild(textarea);
    textarea.select();

    var copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (error) {
      copied = false;
    }

    document.body.removeChild(textarea);
    return copied;
  }

  copyButtons.forEach(function (button) {
    button.addEventListener("click", function () {
      var target = document.getElementById(button.getAttribute("data-copy-target"));

      if (!target) {
        return;
      }

      copyText(target.textContent).then(function (copied) {
        if (status) {
          status.textContent = copied
            ? "Copied to clipboard"
            : "Copy failed — select the code and copy manually";
        }
        button.textContent = copied ? "Copied" : "Copy failed";

        if (copied) {
          button.classList.add("copy-flash");
          window.setTimeout(function () {
            button.classList.remove("copy-flash");
          }, 600);
        }

        window.setTimeout(function () {
          button.textContent = "Copy";
        }, 2000);
      });
    });
  });
})();
