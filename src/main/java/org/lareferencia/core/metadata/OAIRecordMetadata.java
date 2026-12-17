/*
 *   Copyright (c) 2013-2022. LA Referencia / Red CLARA and others
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 *   This file is part of LA Referencia software platform LRHarvester v4.x
 *   For any further information please contact Lautaro Matas <lmatas@gmail.com>
 */

package org.lareferencia.core.metadata;

import lombok.Getter;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lareferencia.core.metadata.OAIMetadataElement.Type;
import org.w3c.dom.DOMException;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.TransformerException;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.regex.Pattern;

/**
 * Represents OAI record metadata with DOM-based XML manipulation capabilities.
 * Provides methods for querying, modifying, and transforming metadata fields using XPath expressions.
 */
public class OAIRecordMetadata {
	
	private static Logger logger = LogManager.getLogger(OAIRecordMetadata.class);
	
	/**
	 * XPath expression representing the identity metadata (the entire document).
	 */
	public static String IDENTITY_METADATA_EXPRESION = ".";
	
	/**
	 * The internal DOM document representation of the metadata.
	 */
	private Document DOMDocument;

	/**
	 * The unique identifier for this OAI record.
	 */
	@Getter
	private String identifier;
	
	/**
	 * The timestamp when this record was created or last modified.
	 */
	@Getter
	@Setter
	private LocalDateTime datestamp;

	/**
	 * The origin source of this metadata record.
	 */
	@Getter
	@Setter
	private String origin;

	/**
	 * The OAI set specification this record belongs to.
	 */
	@Getter
	@Setter
	private String setSpec;
	
	/**
	 * The storage schema used for this metadata.
	 */
	@Getter
	@Setter
	private String storeSchema;

	private static final Pattern SIMPLE_FIELD_PATH = Pattern.compile("[a-zA-Z0-9_.:-]++");

	private static final String EMPTY_DOCUMENT = "<metadata></metadata>";

	/**
	 * Gets the DOM document representation of this metadata.
	 * 
	 * @return the DOM document
	 */
	public Document getDOMDocument() {
		return DOMDocument;
	}

	/**
	 * Constructs OAI record metadata from an XML string.
	 * 
	 * @param identifier the unique identifier for this record
	 * @param xmlString the XML metadata content
	 * @throws OAIRecordMetadataParseException if XML parsing fails
	 */
	public OAIRecordMetadata(String identifier, String xmlString) throws OAIRecordMetadataParseException {

		this.identifier = identifier;

		try {

			DOMDocument = MedatadaDOMHelper.XMLString2Document(xmlString);

		} catch (ParserConfigurationException e) {
			throw new OAIRecordMetadataParseException("Error en configuración del parser. Idenfier" + identifier , e);
		} catch (SAXException e) {
			throw new OAIRecordMetadataParseException("Error parsing xml en: " + identifier, e);
		} catch (IOException e) {
			throw new OAIRecordMetadataParseException("Error desconocido en parsing de  " + identifier, e);
		}
	}

	/**
	 * Constructs an empty OAI record metadata with the specified identifier.
	 * 
	 * @param identifier the unique identifier for this record
	 * @throws OAIRecordMetadataParseException if creating the empty document fails
	 */
	public OAIRecordMetadata(String identifier) throws OAIRecordMetadataParseException {

		this.identifier = identifier;

		try {

			DOMDocument = MedatadaDOMHelper.XMLString2Document(EMPTY_DOCUMENT);

		} catch (ParserConfigurationException e) {
			throw new OAIRecordMetadataParseException("Error en configuración del parser. Idenfier" + identifier , e);
		} catch (SAXException e) {
			throw new OAIRecordMetadataParseException("Error parsing xml en: " + identifier, e);
		} catch (IOException e) {
			throw new OAIRecordMetadataParseException("Error desconocido en parsing de  " + identifier, e);
		}
	}
	
	/**
	 * Constructs OAI record metadata from a DOM node.
	 * 
	 * @param identifier the unique identifier for this record
	 * @param node the DOM node containing the metadata
	 */
	public OAIRecordMetadata(String identifier, Node node) {
		this.identifier = identifier;
		this.DOMDocument = MedatadaDOMHelper.createDocumentFromNode(node);
	}
	
	
	/**
	 * Constructs OAI record metadata from an existing DOM document.
	 * 
	 * @param identifier the unique identifier for this record
	 * @param document the DOM document containing the metadata
	 */
	public OAIRecordMetadata(String identifier, Document document) {
		this.identifier = identifier;
		this.DOMDocument = document;
	}

	/**
	 * Retrieves all occurrences of a field as a list of string values.
	 * 
	 * @param fieldName the name of the field to retrieve
	 * @return list of field values, or empty list if none found
	 */
	public List<String> getFieldOcurrences(String fieldName) {
		
		
		try {
			NodeList nodelist = MedatadaDOMHelper.getNodeList(DOMDocument, XOAIXPATHHelper.getXPATH(fieldName) );
			List<String> contents = new ArrayList<String>(nodelist.getLength());
			
			for (int i = 0; i < nodelist.getLength(); i++) {
				String value = MedatadaDOMHelper.fieldText(nodelist.item(i));
				if (value != null) contents.add(value);
			}
			return contents;

		} catch (TransformerException e) {
			// TODO: mejorar el tratamiento de esto
			e.printStackTrace();
			return new ArrayList<String>(0);
		}
	}

	
	/**
	 * Replaces the content of a field occurrence with new content.
	 * 
	 * @param fieldName the name of the field to replace
	 * @param content the new content for the field
	 */
	public void replaceFieldOcurrence(String fieldName, String content) {
		
		try {
			
			String xpath =  XOAIXPATHHelper.getXPATH(fieldName);
			
			if ( MedatadaDOMHelper.isNodeDefined(DOMDocument,xpath) ) {
				
				Node node = MedatadaDOMHelper.getSingleNode(DOMDocument, xpath);
				MedatadaDOMHelper.setNodeText(node, content);
				
			}
		} catch (DOMException e) {
			logger.error("Error en remplazo de valor de metadato:" +fieldName);
			e.printStackTrace();
		} 
		
		catch (TransformerException e) {
			logger.error("Error en reemplazo de valor de metadato:" +fieldName);
			e.printStackTrace();
		}
	}
	
	/**
	 * Removes all occurrences of a field from the metadata.
	 * 
	 * @param fieldName the name of the field to remove
	 */
	public void removeFieldOcurrence(String fieldName) {
		
		try {
			
			String xpath =  XOAIXPATHHelper.getXPATH(fieldName);
			
			if ( MedatadaDOMHelper.isNodeDefined(DOMDocument,xpath) ) {
				
				NodeList nodes = MedatadaDOMHelper.getNodeList(DOMDocument, xpath);
				
				for (int i=0; i<nodes.getLength();i++)
					MedatadaDOMHelper.removeNodeAndEmptyParents(nodes.item(i));
			}
			
		} catch (DOMException e) {
			logger.error("Error remoción de valor de metadato:" +fieldName);
			e.printStackTrace();
		} 
		
		catch (TransformerException e) {
			logger.error("Error remoción de valor de metadato:" +fieldName);
			e.printStackTrace();
		}
	}
	
	/**
	 * Removes a specific DOM node and its empty parent nodes from the metadata.
	 * 
	 * @param node the node to remove
	 */
	public void removeNode(Node node) {
		
		try {
		  MedatadaDOMHelper.removeNodeAndEmptyParents(node);
		} catch (DOMException e) {
			logger.error("Error remoción de nodo");
			e.printStackTrace();
		} 
		
		catch (TransformerException e) {
			logger.error("Error remoción de nodo");
			e.printStackTrace();
		}
	}
	
	/**
	 * Adds a new occurrence of a field with the specified content.
	 * 
	 * @param fieldName the name of the field to add
	 * @param content the content for the new field occurrence
	 */
	public void addFieldOcurrence(String fieldName, String content) {
		try {
			List<OAIMetadataElement> path = XOAIXPATHHelper.getXPATHList(fieldName);
			OAIMetadataElement target = path.get(path.size() - 1);
			boolean literalField = target.getType() == Type.field && fieldName.indexOf('\'') < 0;

			Node parent;
			if (literalField) {
				parent = SIMPLE_FIELD_PATH.matcher(fieldName).matches() ? uniqueFieldParent(path) : null;
				if (parent == null) {
					// The first matching field can belong to a later branch with the same name.
					Node existing = MedatadaDOMHelper.getSingleNode(DOMDocument, target.getXpath());
					parent = existing != null ? existing.getParentNode() : findOrCreateFieldParent(path);
				}
			} else {
				parent = MedatadaDOMHelper.getSingleNode(DOMDocument, XOAIXPATHHelper.getRootXPATH());
				for (int i = 0; i < path.size() - 1; i++) {
					OAIMetadataElement element = path.get(i);
					String xpath = element.getXpath();
					if (!MedatadaDOMHelper.isNodeDefined(DOMDocument, xpath)) {
						MedatadaDOMHelper.addChildElementWithNameAttr(parent, element.getType().toString(), element.getName());
					}
					parent = MedatadaDOMHelper.getSingleNode(DOMDocument, xpath);
				}

				// Element selectors ($) and paths containing quotes keep their historical lookup order.
				if (MedatadaDOMHelper.isNodeDefined(DOMDocument, target.getXpath())) {
					Node existing = MedatadaDOMHelper.getSingleNode(DOMDocument, target.getXpath());
					parent = target.getType() == Type.field ? existing.getParentNode() : existing;
				} else if (target.getType() == Type.element) {
					parent = MedatadaDOMHelper.addChildElementWithNameAttr(parent, Type.element.toString(), target.getName());
				}
			}
			String name = target.getType() == Type.field ? target.getName() : "value";
			Node field = MedatadaDOMHelper.addChildElementWithNameAttr(parent, Type.field.toString(), name);
			MedatadaDOMHelper.setNodeText(field, content);
		} catch (DOMException | TransformerException e) {
			logger.error("Error en agregador de metadato:" + fieldName);
			e.printStackTrace();
		}
	}

    /**
     * Append a sibling qualifier for a complete occurrence. Comparing the whole
     * group keeps equal scores on different values and distinct evidence for a value.
     */
    public boolean addStructuredOccurrence(String destination, Map<String, String> fields) throws TransformerException {
        if (!destination.matches("[\\w-]+(?:\\.[\\w-]+){2}") || !fields.containsKey("value"))
            throw new IllegalArgumentException("Expected a qualified destination and a value");
        var path = XOAIXPATHHelper.getXPATHList(destination);
        // Drop the implicit :value so the parent is the container, not the qualifier.
        var elements = path.subList(0, path.size() - 1);
        var qualifier = elements.get(elements.size() - 1);
        Node parent = uniqueFieldParent(elements);
        if (parent == null) {
            // A repeated ancestor can contain a match in any of its branches.
            for (Node node : MedatadaDOMHelper.getListOfNodes(DOMDocument, qualifier.getXpath())) {
                if (sameOccurrence(node, fields)) return false;
            }
            parent = findOrCreateFieldParent(elements);
        } else {
            for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
                if (node instanceof Element element && "element".equals(element.getLocalName())
                        && qualifier.getName().equals(element.getAttribute("name"))
                        && sameOccurrence(element, fields)) return false;
            }
        }
        Element occurrence = DOMDocument.createElementNS(parent.getNamespaceURI(), "element");
        occurrence.setAttribute("name", qualifier.getName());
        fields.forEach((name, text) -> {
            Element field = DOMDocument.createElementNS(occurrence.getNamespaceURI(), "field");
            field.setAttribute("name", name);
            field.setTextContent(text);
            occurrence.appendChild(field);
        });
        parent.appendChild(occurrence);
        return true;
    }

    private static boolean sameOccurrence(Node node, Map<String, String> fields) {
        var seen = new HashSet<String>();
        for (Node part = node.getFirstChild(); part != null; part = part.getNextSibling()) {
            if (!(part instanceof Element field)) continue;
            String name = field.getAttribute("name");
            if (!"field".equals(field.getLocalName()) || !seen.add(name)
                    || !field.getTextContent().equals(fields.get(name))) return false;
        }
        return seen.size() == fields.size();
    }

	// A literal field with one possible parent needs no XPath query. If a path branches,
	// leave the DOM untouched so XPath can choose the historical first match.
	private Node uniqueFieldParent(List<OAIMetadataElement> path) throws TransformerException {
		Node parent = DOMDocument.getDocumentElement();
		if (parent == null || !"metadata".equals(parent.getLocalName())) {
			return null;
		}
		for (int i = 0; i < path.size() - 1; i++) {
			String name = path.get(i).getName();
			Node match = null;
			for (Node child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
				if (child instanceof Element element) {
					if (element.getLocalName() == null) {
						return null;
					}
					if ("element".equals(element.getLocalName()) && element.hasAttributeNS(null, "name")
							&& name.equals(element.getAttributeNS(null, "name"))) {
						if (match != null) {
							return null;
						}
						match = child;
					}
				}
			}
			parent = match != null ? match : MedatadaDOMHelper.addChildElementWithNameAttr(parent, "element", name);
		}
		return parent;
	}

	/** Checks the text of the destination fields, including empty elements after an XML round trip. */
	public boolean containsFieldValue(String fieldName, String value) {
		List<OAIMetadataElement> path = XOAIXPATHHelper.getXPATHList(fieldName);
		OAIMetadataElement target = path.get(path.size() - 1);
		String xpath = target.getXpath();
		if (target.getType() == Type.element) {
			// An element selector ($) writes its content into a child field named value.
			xpath += "/*[local-name()='field' and @name='value']";
		}
		try {
			NodeList fields = MedatadaDOMHelper.getNodeList(DOMDocument, xpath);
			String text = value == null ? "" : value;
			for (int i = 0; i < fields.getLength(); i++) {
				if (text.equals(fields.item(i).getTextContent())) {
					return true;
				}
			}
			return false;
		} catch (TransformerException e) {
			throw new IllegalArgumentException("Cannot select field " + fieldName, e);
		}
	}

	// Look up complete prefixes so repeated branches keep their document order. Once a
	// prefix is absent, its descendants are absent too and can be created directly.
	private Node findOrCreateFieldParent(List<OAIMetadataElement> path) throws TransformerException {
		int firstMissing = path.size() - 1; // Exclude the terminal field.
		Node parent = null;
		while (firstMissing > 0) {
			parent = MedatadaDOMHelper.getSingleNode(DOMDocument, path.get(firstMissing - 1).getXpath());
			if (parent != null) {
				break;
			}
			firstMissing--;
		}
		if (parent == null) {
			parent = MedatadaDOMHelper.getSingleNode(DOMDocument, XOAIXPATHHelper.getRootXPATH());
		}
		for (int i = firstMissing; i < path.size() - 1; i++) {
			parent = MedatadaDOMHelper.addChildElementWithNameAttr(parent, Type.element.toString(), path.get(i).getName());
		}
		return parent;
	}


	/**
	 * Gets the content of a field that starts with a specified prefix, removing the prefix.
	 * 
	 * @param fieldname the name of the field to query
	 * @param prefix the prefix to match and remove
	 * @return the field content with the prefix removed, or "UNKNOWN" if not found
	 */
	public String getFieldPrefixedContent(String fieldname, String prefix) {

		String name = "UNKNOWN";

		for (Node node : getFieldNodes(fieldname)) {

			String occr = MedatadaDOMHelper.fieldText(node);

			if (occr.startsWith(prefix))
				name = occr.substring(prefix.length()).trim();
		}

		return name;
	}

	
	/**
	 * Gets a list of field nodes matching the specified XPath expression.
	 * 
	 * @param xpathSelector the XPath expression to evaluate
	 * @return list of matching nodes, or empty list if none found
	 */
    public List<Node> getFieldNodesByXPath (String xpathSelector) {
        

        try {

            return MedatadaDOMHelper.getListOfTextNodes(DOMDocument, xpathSelector );

        } catch (Exception e) {
            // TODO: mejorar el tratamiento de esto
            e.printStackTrace();
            return new ArrayList<Node>(0);
        }
    }

	
	/**
	 * Gets a list of field nodes for the specified field name.
	 * 
	 * @param fieldName the name of the field
	 * @return list of text nodes for the field, or empty list if none found
	 */
	public List<Node> getFieldNodes(String fieldName) {
		

		try {

			return MedatadaDOMHelper.getListOfTextNodes(DOMDocument, XOAIXPATHHelper.getXPATH(fieldName) );

		} catch (Exception e) {
			// TODO: mejorar el tratamiento de esto
			e.printStackTrace();
			return new ArrayList<Node>(0);
		}
	}
	

	
    /** Select field elements for cleanup, including elements without a text child. */
    public List<Node> getFieldNodesIncludingEmpty(String fieldName) {
        try {
            NodeList nodes = MedatadaDOMHelper.getNodeList(DOMDocument, XOAIXPATHHelper.getXPATH(fieldName));
            List<Node> result = new ArrayList<>(nodes.getLength());
            for (int i = 0; i < nodes.getLength(); i++) {
                Node node = nodes.item(i);
                if (node.getNodeType() == Node.ELEMENT_NODE &&
                        ("field".equals(node.getLocalName()) || "field".equals(node.getNodeName()))) {
                    result.add(node);
                }
            }
            return result;
        } catch (TransformerException e) {
            throw new IllegalArgumentException("Cannot select field " + fieldName, e);
        }
    }

	/**
	 * Extracts bitstream (file) metadata from this record.
	 * 
	 * @return list of bitstream metadata objects
	 */
	public List<OAIMetadataBitstream> getBitstreams() {
		
		List<OAIMetadataBitstream> bundles = new ArrayList<OAIMetadataBitstream>();
		
		try {
			
			List<Node> bundleNodes = MedatadaDOMHelper.getListOfNodes(
					DOMDocument, XOAIXPATHHelper.getXPATH("bundles.bundle", false, true) 
			);
			
			
			for (int i=0; i<bundleNodes.size(); i++ ) {
				
				
				Node bundleNode = bundleNodes.get(i);
				
				
				Document bundleDoc = MedatadaDOMHelper.createDocumentFromNode(bundleNode);
				
				//System.out.println( MedatadaDOMHelper.Node2XMLString(bundleDoc) );
				
				List<Node> bitstreamNodes = MedatadaDOMHelper.getListOfNodes(
						bundleDoc, XOAIXPATHHelper.getXPATH("bundle.bitstreams.bitstream", false, false)) ;
				
				
				String type = MedatadaDOMHelper.getSingleString(bundleDoc, XOAIXPATHHelper.getXPATH("bundle:name", true, false) );
				
				
				for (Node bitstreamNode : bitstreamNodes ) {
					
					OAIMetadataBitstream bitstream = new OAIMetadataBitstream();
					bitstream.setType(type);
					
					for ( int j = 0; j < bitstreamNode.getChildNodes().getLength(); j++ ) {
				
						Node propertyNode = bitstreamNode.getChildNodes().item(j);
						
						if ( propertyNode.getAttributes() != null && propertyNode.getAttributes().getLength() > 0 
								&& propertyNode.getAttributes().getNamedItem("name") != null ) {
						
							switch ( propertyNode.getAttributes().getNamedItem("name").getTextContent() ) {
								
								case "name":
									bitstream.setName( propertyNode.getFirstChild().getTextContent() );
									break;
									
								case "url":
									bitstream.setUrl(new URI(URLDecoder.decode(propertyNode.getFirstChild().getTextContent(), "UTF-8")).toURL().toString());
									break;
									
								case "size":
									bitstream.setSize( propertyNode.getFirstChild().getTextContent() );
									break;
								
								case "format":
									bitstream.setFormat( propertyNode.getFirstChild().getTextContent() );
									break;
									
								case "checksum":
									bitstream.setChecksum( propertyNode.getFirstChild().getTextContent() );
									break;
								
								case "sid":
									try {
										bitstream.setSid(Integer.parseInt(propertyNode.getTextContent().trim()));
									} catch (NumberFormatException invalidSid) {
										// Retain the positional fallback used by older records.
										bitstream.setSid(10*i+j);
									}
									break;
								
								
								default:
									break;
							}
						}
					}
					
					bundles.add(bitstream);
					
				}
			}
			
		} catch (Exception e) {
			
			logger.debug( "Problemas en getBundles :: " + e.getMessage());
		}
		
		
		logger.debug("bundles " + bundles.toString());
		
		return bundles;
	}
	

	@Override
	public String toString() {
			return MedatadaDOMHelper.document2XMLString(this.DOMDocument);
		
	}

	
	
	/////////////////////////////////////////////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////// V4 Metadata API ///////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////////////////////////////////////////////
	
	/**
	 * Gets metadata occurrences for the specified field expression.
	 * Returns this metadata object if the expression is the identity expression.
	 * 
	 * @param metadataExpression the field expression or identity marker
	 * @return list of metadata objects matching the expression
	 */
	public List<OAIRecordMetadata> getFieldMetadataOccurrences(String metadataExpression) {
		
		List< OAIRecordMetadata > result = new ArrayList<OAIRecordMetadata>();
		
		// If the expresion is identity, then return a list with this metadata object
		if ( metadataExpression.equals(IDENTITY_METADATA_EXPRESION) ) {
			result.add(this);
			return result;
		}
		
		try {
			String xpath = XOAIXPATHHelper.getXPATH(metadataExpression, false, false);
			List<Node> nodes = MedatadaDOMHelper.getListOfNodes(DOMDocument, xpath);
					
			for (Node n : nodes ) {
				result.add( new OAIRecordMetadata(this.identifier, n) );
			}
			
			return result;

		} catch (Exception e) {
			// TODO: mejorar el tratamiento de esto
			logger.error( "OAIRecordMetadata.getFieldOAIMetatadaList:" + metadataExpression + " error: " + e.getMessage() );
			return result;
		}
	}
	
	/**
	 * Gets metadata occurrences matching a raw XPath expression.
	 * 
	 * @param xpathExpression the XPath expression to evaluate
	 * @return list of metadata objects for matching nodes
	 */
	public List<OAIRecordMetadata> getFieldMetadataOccurrencesFromXPATHExpression(String xpathExpression) {
		
		List< OAIRecordMetadata > result = new ArrayList<OAIRecordMetadata>();
		
		try {
			List<Node> nodes = MedatadaDOMHelper.getListOfNodes(DOMDocument, xpathExpression);
					
			for (Node n : nodes ) {
				result.add( new OAIRecordMetadata(this.identifier, n) );
			}
			
			return result;

		} catch (Exception e) {
			// TODO: mejorar el tratamiento de esto
			logger.error( "OAIRecordMetadata.getFieldOAIMetatadaListFromXPATH:" + xpathExpression + " error: " + e.getMessage() );
			return result;
		}
	}
	
	/**
	 * Gets the value of a field as a string.
	 * 
	 * @param fieldName the name of the field
	 * @return the field value, or empty string if not found
	 */
	public String getFieldValue(String fieldName) {
		
		try {
			return MedatadaDOMHelper.getSingleString(DOMDocument, XOAIXPATHHelper.getXPATH(fieldName, true, false) );
		} catch (TransformerException e) {
			// TODO Auto-generated catch block
			logger.error( "OAIRecordMetadata.getFieldValue:" + fieldName + " error: " + e.getMessage() );
			return "";
		}
	
	}
	
	/**
	 * Gets the value of a field using a raw XPath expression.
	 * 
	 * @param xpathExpression the XPath expression to evaluate
	 * @return the field value, or empty string if not found
	 */
	public String getFieldValueFromXPATHExpression(String xpathExpression) {
		
		try {
			return MedatadaDOMHelper.getSingleString(DOMDocument, xpathExpression );
		} catch (TransformerException e) {
			// TODO Auto-generated catch block
			logger.error( "OAIRecordMetadata.getFieldValueFromXpath:" + xpathExpression + " error: " + e.getMessage() );
			return "";
		}
	
	}
	
	/**
	 * Gets a field value if  element (fieldName) contains a subelemement (selectoFieldName) with field value == selectorValue 
	 * 
	 * @param fieldName field name 
	 * @param discriminatorFieldName subfield to be used as discriminator
	 * @param discriminatorValue discriminator value 
	 * @return field value if field with selector exists or null otherwise
	 */
	public String getFieldValue(String fieldName, String discriminatorFieldName, String discriminatorValue) {
		
		for ( OAIRecordMetadata candidate : this.getFieldMetadataOccurrences(fieldName) ) {
			
			if ( candidate.getFieldValue(discriminatorFieldName).equals( discriminatorValue ) ) 
				return candidate.getFieldValue(fieldName);
			
		}
		
		return null;
	
	}


	

}
